import asyncio
import os
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task
from mcp.shared.exceptions import MCPError

from hub import isolation
from hub.runtimes.codex import CodexRuntime
from hub.server import build_server
from tests.helpers import FakeRuntime, assign_task, call, until


async def test_unsupported_runtime_and_taskstop(tmp_path):
    runtime = FakeRuntime()
    async with Client(build_server([runtime], home=tmp_path / "home", project=tmp_path)) as client:
        catalog = (await call(client, "catalog"))["runtimes"]["fake"]
        assert catalog["supports"] == []
        assert set(catalog["unsupported"]) == {"steer", "interrupt", "archive", "unarchive", "delete"}
        running = await call_tool_task(client, "assign", {"name": "worker", "text": "wait"})
        await until(lambda: call(client, "list"), lambda rows: rows and rows[0]["state"] == "running")
        with pytest.raises(ToolError, match="fake does not support steer.*assign"):
            await call(client, "steer", session="worker", text="more")
        with pytest.raises(ToolError, match="fake does not support interrupt.*cannot be stopped") as explicit:
            await call(client, "interrupt", session="worker")
        with pytest.raises(MCPError) as stopped:
            await running.cancel()
        assert str(explicit.value) == str(stopped.value)
        queued = await call_tool_task(client, "assign", {"session": "worker", "text": "drop"})
        latest = await until(lambda: call(client, "result", session="worker"), lambda job: job["state"] == "queued")
        sid = latest["session"]
        for op in ("archive", "unarchive", "delete"):
            with pytest.raises(ToolError, match="running or queued"):
                await call(client, op, session="worker")
        assert not (await call(client, "prune", older_than=1e-9))["archived"]
        await queued.cancel()
        assert (await queued.status()).status == "cancelled"
        assert (await call(client, "result", job=latest["id"]))["state"] == "interrupted"
        runtime.release.set()
        assert (await running.result()).data["result"] == "echo: wait"
        events = (await call(client, "transcript", session=sid))["events"]
        assert events[-1]["kind"] == "agent_message" and events[-1]["text"] == "echo: wait"
        with pytest.raises(ToolError, match="already in use"):
            await call(client, "assign", name="worker", text="new")
        with pytest.raises(ToolError, match="fake does not support archive.*was hidden"):
            await call(client, "archive", session="worker")
        assert not await call(client, "list") and len(await call(client, "list", archived=True)) == 1
        with pytest.raises(ToolError, match="fake does not support unarchive.*was restored"):
            await call(client, "unarchive", session="worker")
        assert not await call(client, "list", archived=True)
        pruned = await call(client, "prune", older_than=0)
        assert pruned["archived"] == [sid] and "vendor session" in pruned["warnings"][0]
        assert (await assign_task(client, session="worker", text="continue"))["result"] == "echo: continue"
        assert not await call(client, "list", archived=True)
        with pytest.raises(ToolError, match="fake does not support delete.*vendor session remains"):
            await call(client, "delete", session="worker")
        assert len(runtime.vendor_sessions) == 1 and not await call(client, "list")
        assert not app_settings(tmp_path).exists()


async def test_plain_assign_returns_before_answer_and_reports_progress(tmp_path):
    runtime = FakeRuntime()
    app = build_server([runtime], home=tmp_path / "home", project=tmp_path)
    async with Client(app, mode="legacy") as client:
        try:
            async with asyncio.timeout(3):
                job = await call(client, "assign", name="plain", text="wait")
            assert job["name"] == "plain" and job["state"] == "queued"
            assert "list" in job["message"] and "result" in job["message"]
            running = await until(lambda: call(client, "result", job=job["id"]), lambda row: row["state"] == "running")
            assert running["started_at"] > 0 and running["seconds_since_last_event"] is None
            assert running["latest_message"] == "wait"
            pending = await call(client, "assign", session="plain", text="follow up")
            assert pending["name"] == "plain" and pending["session"] == job["session"]
            runtime.on_event({"kind": "agent_message", "text": "partly done"})
            running = await call(client, "result", job=job["id"])
            assert running["latest_message"] == "partly done"
            assert running["seconds_since_last_event"] >= 0
            first, second = (await call(client, "list"))[0]["unfinished_jobs"]
            assert first["id"] == job["id"] and first["state"] == "running"
            assert first["started_at"] == running["started_at"] and first["seconds_since_last_event"] >= 0
            assert second == {"id": pending["id"], "state": "queued", "started_at": None,
                              "seconds_since_last_event": None}
        finally:
            runtime.release.set()
        finished = await until(lambda: call(client, "result", job=job["id"]), lambda row: row["state"] == "done")
        assert finished["result"] == "echo: wait"


async def test_local_interrupt_during_worker_start(tmp_path):
    opening, release = asyncio.Event(), asyncio.Event()

    class OpeningRuntime(FakeRuntime):
        supports = {"interrupt"}

        async def open(self, cwd, model, effort):
            opening.set()
            await release.wait()
            return await super().open(cwd, model, effort)

        async def interrupt(self, session):
            pytest.fail("the vendor turn has not started")

        async def send(self, session, text, on_event, stop):
            pytest.fail("a stopped job must not send its message")

    app = build_server([OpeningRuntime()], home=tmp_path / "home", project=tmp_path)
    async with Client(app, mode="legacy") as client:
        try:
            async with asyncio.timeout(3):
                job = await call(client, "assign", name="opening", text="stop before send")
                await opening.wait()
                assert (await call(client, "interrupt", session="opening"))["job"] == job["id"]
        finally:
            release.set()
        stopped = await until(lambda: call(client, "result", job=job["id"]),
                              lambda row: row["state"] == "interrupted")
        assert stopped["result"] == ""


def app_settings(project):
    return project / ".worker-hub.yaml"


async def test_project_settings_are_reloaded(tmp_path, fake_codex):
    folder = tmp_path / "elsewhere"
    folder.mkdir()
    options = {"home": tmp_path / "home", "project": tmp_path}
    async with Client(build_server([FakeRuntime(), CodexRuntime()], **options)) as client:
        with pytest.raises(ToolError, match="needs a name"):
            await call(client, "assign", text="test")
        with pytest.raises(ToolError, match="unknown runtime"):
            await call(client, "assign", name="bad", text="test", runtime="other")
        path = app_settings(tmp_path)
        path.write_text("disabled: [fake, missing]\n")
        catalog = await call(client, "catalog")
        assert catalog["default_folder"] == str(tmp_path.resolve())
        assert catalog["runtimes"]["fake"]["disabled"] and "missing" in catalog["warnings"][0]
        job = await call(client, "assign", name="codex-session", text="test", folder=folder.name, effort="high")
        row, = await call(client, "list")
        assert (row["runtime"], row["folder"], row["project"]) == ("codex", str(folder.resolve()),
                                                                  str(tmp_path.resolve()))
        with pytest.raises(ToolError, match="keeps"):
            await call(client, "assign", session=job["session"], text="follow up", effort="low")
        path.write_text("disabled: [codex]")
        with pytest.raises(ToolError, match="codex is disabled"):
            await call(client, "assign", session=job["session"], text="follow up")
        with pytest.raises(ToolError, match="codex is disabled"):
            await call(client, "assign", name="new", runtime="codex", text="test")
        assert (await assign_task(client, name="fake-session", text="test"))["result"] == "echo: test"
        path.write_text("disabled: [fake, codex]")
        with pytest.raises(ToolError, match="No runtime is enabled"):
            await call(client, "assign", name="new", text="test")
        for invalid in ("disabled: [", "disabled: codex", "disabled: [false]"):
            path.write_text(invalid)
            assert "Invalid project settings" in (await call(client, "catalog"))["warnings"][0]
            with pytest.raises(ToolError, match="Invalid project settings"):
                await call(client, "assign", name="new", text="test")


async def test_owner_locks_and_recovery(tmp_path):
    options = {"home": tmp_path / "home", "project": tmp_path}
    runtime = FakeRuntime()
    original = build_server([runtime], owner="alice", **options)
    same_owner = build_server([FakeRuntime()], owner="alice", **options)
    observer = build_server([FakeRuntime()], owner="bob", **options)
    async with Client(observer) as bob, Client(same_owner) as alice2:
        async with Client(original) as alice:
            job = await assign_task(alice, name="idle", text="done")
            sid = job["session"]
            running = await call_tool_task(alice, "assign", {"name": "active", "text": "wait"})
            active = await until(lambda: call(alice, "list"), lambda rows: rows[0]["state"] == "running")
            active_id = active[0]["id"]
            queued = await call_tool_task(alice, "assign", {"session": "active", "text": "queued"})
            latest = await until(lambda: call(alice2, "result", session=active_id),
                                 lambda job: job["state"] == "queued")
            # A different idle session can complete in the same server and folder.
            another = await assign_task(alice, name="another", text="done")
            assert another["state"] == "done"
            assert not await call(bob, "list")
            assert all(row["owner_active"] for row in await call(bob, "list", all=True))
            assert (await call(bob, "result", job=job["id"]))["state"] == "done"
            assert (await call(bob, "transcript", session=sid))["events"]
            for op in ("archive", "delete", "unarchive"):
                with pytest.raises(ToolError, match="read-only"):
                    await call(bob, op, session=sid)
            with pytest.raises(ToolError, match="read-only"):
                await call(bob, "assign", session=sid, text="test")
            assert not (await call(bob, "prune", older_than=1e-9))["archived"]
            runtime.release.set()
            assert (await running.result()).data["state"] == "done"
            assert (await queued.result()).data["id"] == latest["id"]
        assert all(row["owner_active"] for row in await call(bob, "list", all=True))
    async with Client(observer) as bob:
        assert all(not row["owner_active"] for row in await call(bob, "list", all=True))
        with pytest.raises(ToolError, match="record was hidden"):
            await call(bob, "archive", session=sid)
        assert any(row["id"] == sid for row in await call(bob, "list", all=True, archived=True))
        with pytest.raises(ToolError, match="record was removed"):
            await call(bob, "delete", session=sid)
        assert not await call(bob, "list", all=True, archived=True)


async def test_inactive_duplicate_names_require_session_id(tmp_path):
    options = {"home": tmp_path / "state", "project": tmp_path}
    jobs = []
    for owner in ("first", "second"):
        async with Client(build_server([FakeRuntime()], owner=owner, **options)) as previous:
            jobs.append(await assign_task(previous, name="duplicate", text=owner))
    async with Client(build_server([FakeRuntime()], owner="current", **options)) as current:
        for tool, args in (("assign", {"text": "resume"}), ("result", {}), ("transcript", {})):
            with pytest.raises(ToolError, match="ambiguous.*session ID"):
                await call(current, tool, session="duplicate", **args)
        assert {row["owner"] for row in await call(current, "list")} == {"first", "second"}
        adopted = await assign_task(current, session=jobs[0]["session"], text="resume")
        assert (await call(current, "result", session="duplicate"))["id"] == adopted["id"]
        assert {row["owner"] for row in await call(current, "list")} == {"current", "second"}


async def test_existing_database_migrates_without_losing_results(tmp_path):
    home = tmp_path / "home"
    runtime = FakeRuntime()
    options = {"home": home, "project": tmp_path, "owner": "same-owner"}
    async with Client(build_server([runtime], **options)) as client:
        old_job = await assign_task(client, name="worker", text="done")
    with closing(sqlite3.connect(home / "hub.db")) as db:
        db.executescript("ALTER TABLE jobs DROP COLUMN started_at; ALTER TABLE jobs DROP COLUMN last_runtime_event_at;")
        db.execute("CREATE TABLE controls (id TEXT PRIMARY KEY)")
    async with Client(build_server([runtime], **options)) as client:
        assert await call(client, "result", job=old_job["id"]) == old_job
        followed = await assign_task(client, session="worker", text="follow up")
        assert followed["session"] == old_job["session"] and followed["result"] == "echo: follow up"
    with closing(sqlite3.connect(home / "hub.db")) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name='controls'").fetchone() is None


@pytest.mark.parametrize(("client", "command"), [
    ("claude", ["mcp", "add", "--scope", "user", "worker-hub", "-e"]),
    ("codex", ["mcp", "add", "worker-hub", "--env"]),
])
def test_registration_uses_user_scope_without_project_files(tmp_path, client, command):
    src = Path(__file__).resolve().parents[1]
    project, home, bin_dir = [tmp_path / name for name in ("project with spaces", "install home", "bin")]
    for path in (project, home, bin_dir):
        path.mkdir()
    cli = bin_dir / client
    cli.write_text('#!/bin/sh\npwd -P\nprintf "%s\\n" "$@"\n')
    cli.chmod(0o755)
    python = home / ".venv/bin/python"
    process = subprocess.run(
        [str(src / "scripts/register.sh"), client], cwd=project,
        env={**os.environ, "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"], "WORKER_HUB_HOME": str(home)},
        check=True, capture_output=True, text=True,
    )
    expected = [str(project), *command, f"WORKER_HUB_HOME={home}", "--", str(python), "-P", "-m", "hub.server"]
    assert process.stderr == ""
    assert process.stdout.splitlines() == expected
    assert not list(project.iterdir())


def test_antigravity_registration_refuses_worker_only_runtime(tmp_path):
    src = Path(__file__).resolve().parents[1]
    process = subprocess.run(
        [str(src / "scripts/register.sh"), "antigravity"], cwd=tmp_path,
        env={**os.environ, "WORKER_HUB_HOME": str(tmp_path / "missing install")}, capture_output=True, text=True,
    )
    assert process.returncode == 2
    assert process.stdout == ""
    assert process.stderr == "Antigravity is supported as a worker only.\n"
    assert not list(tmp_path.iterdir())


async def test_project_uses_first_root_then_falls_back(tmp_path, monkeypatch):
    first, second, fallback = [tmp_path / name for name in ("first % root", "second", "fallback")]
    for path in (first, second, fallback):
        path.mkdir()
    monkeypatch.chdir(fallback)
    monkeypatch.delenv("WORKER_HUB_PROJECT", raising=False)
    app = build_server([FakeRuntime()], home=tmp_path / "home")
    async with Client(app, mode="legacy", roots=[first.as_uri(), second.as_uri()]) as client:
        assert (await call(client, "catalog"))["default_folder"] == str(first)
        await call(client, "assign", name="root", text="test")
        row, = await call(client, "list")
        assert (row["project"], row["folder"]) == (str(first), str(first))
        client.set_roots([second.as_uri()])
        assert (await call(client, "catalog"))["default_folder"] == str(second)
        client.set_roots([])
        assert (await call(client, "catalog"))["default_folder"] == str(fallback)

    monkeypatch.setenv("WORKER_HUB_PROJECT", str(second))
    async with Client(build_server([FakeRuntime()], home=tmp_path / "home"), mode="legacy",
                      roots=[first.as_uri()]) as client:
        assert (await call(client, "catalog"))["default_folder"] == str(second)


@pytest.mark.parametrize("default", ["/", str(Path.home())])
async def test_new_session_requires_explicit_folder_at_root_or_home(tmp_path, default):
    app = build_server([FakeRuntime()], home=tmp_path / "home", project=default)
    async with Client(app, mode="legacy") as client:
        with pytest.raises(ToolError, match="Pass folder"):
            await call(client, "assign", name="worker", text="test")
        job = await call(client, "assign", name="worker", text="test", folder=str(tmp_path))
        assert job["state"] == "queued"
        assert (await call(client, "assign", session="worker", text="follow up"))["state"] == "queued"


async def test_assign_checks_call_project_and_saved_folder(tmp_path, monkeypatch):
    project, work, other = [tmp_path / name for name in ("project", "work", "other")]
    for path in (project, work, other):
        path.mkdir()
    monkeypatch.delenv("WORKER_HUB_PROJECT", raising=False)
    app = build_server([FakeRuntime()], home=tmp_path / "home")
    async with Client(app, mode="legacy", roots=[project.as_uri()]) as client:
        await call(client, "assign", name="worker", folder=str(work), text="start")
        app_settings(project).write_text("disabled: [fake]")
        with pytest.raises(ToolError, match="fake is disabled in .*project/"):
            await call(client, "assign", session="worker", text="continue")
        client.set_roots([other.as_uri()])
        assert (await call(client, "assign", session="worker", text="continue"))["state"] == "queued"
        app_settings(work).write_text("disabled: [fake]")
        with pytest.raises(ToolError, match="fake is disabled in .*work/"):
            await call(client, "assign", session="worker", text="continue")
        with pytest.raises(ToolError, match="No runtime is enabled"):
            await call(client, "assign", name="new", text="test", folder=str(work))
        app_settings(work).write_text("disabled: [")
        with pytest.raises(ToolError, match="Invalid project settings in .*work/"):
            await call(client, "assign", session="worker", text="continue")


async def test_recursion_guard_environment_exposes_no_tools(tmp_path, monkeypatch):
    monkeypatch.setenv("WORKER_HUB_INSIDE", "1")
    home = tmp_path / "blocked"
    async with Client(build_server(home=home), mode="legacy") as client:
        assert await client.list_tools() == []
        assert "WORKER_HUB_INSIDE=1" in client.initialize_result.instructions
    assert not home.exists()


async def test_missing_process_table_keeps_tools_and_warns(tmp_path, monkeypatch):
    def missing_ps():
        raise FileNotFoundError("ps")

    monkeypatch.setattr(isolation, "process_table", missing_ps)
    monkeypatch.delenv("WORKER_HUB_INSIDE", raising=False)
    app = build_server([FakeRuntime()], home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        assert len(await client.list_tools()) == 11
        warnings = (await call(client, "catalog"))["warnings"]
        assert warnings == ["Process ancestry could not be read. The recursion guard is using WORKER_HUB_INSIDE alone."]


@pytest.mark.parametrize(("override", "fallback"), [("custom-owner", "legacy-owner"), (None, "legacy-owner")])
async def test_owner_environment_precedence(tmp_path, monkeypatch, override, fallback):
    monkeypatch.setenv("CLAUDE_CODE_HOST_SESSION_ID", fallback)
    if override:
        monkeypatch.setenv("WORKER_HUB_OWNER", override)
    else:
        monkeypatch.delenv("WORKER_HUB_OWNER", raising=False)
    app = build_server([FakeRuntime()], home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        await call(client, "assign", name="owner", text="test")
        row, = await call(client, "list")
        assert row["owner"] == (override or fallback)


def test_install_copies_runner_and_uses_its_venv(tmp_path):
    src = Path(__file__).resolve().parents[1]
    home = tmp_path / "install"
    bin_dir = home / ".venv/bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > install-args\n')
    python.chmod(0o755)
    subprocess.run([str(src / "scripts/install.sh")], env={**os.environ, "WORKER_HUB_HOME": str(home)},
                   check=True, capture_output=True)
    assert (home / "hub/server.py").read_bytes() == (src / "hub/server.py").read_bytes()
    assert (home / "pyproject.toml").is_file()
    assert os.access(home / "scripts/register.sh", os.X_OK)
    assert (home / "install-args").read_text().splitlines() == [
        "-m", "pip", "install", "-e", ".", "claude-agent-sdk==0.2.190", "agent-client-protocol==1.1.0",
    ]
