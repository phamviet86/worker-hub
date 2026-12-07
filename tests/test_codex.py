import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager, suppress
from functools import partial
from itertools import count
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.client.transports import StdioTransport
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task
from mcp.shared.exceptions import MCPError

from hub import notifications
from hub.jobs import final_questions
from hub.server import build_server
from tests.helpers import FakeRuntime, assign_task, call, until

pytestmark = pytest.mark.usefixtures("fake_codex")


def codex_meta(thread="main-thread", trigger="user", client="codex-mcp-client"):
    return {
        "threadId": thread,
        "io.modelcontextprotocol/clientInfo": {"name": client},
        "x-codex-turn-metadata": {"thread_id": thread, "turn_trigger": trigger},
    }


async def test_interactive_codex_gets_safe_terminal_notifications(tmp_path, fake_codex):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    expected = {}
    async with Client(app, mode="legacy") as client:
        assert "Interactive Codex CLI" in client.initialize_result.instructions
        for state, text in (("done", "private worker answer"), ("needs_input", "request item/tool/requestUserInput"),
                            ("failed", "fail")):
            thread = f"main-{state}"
            meta = codex_meta(thread)
            if state == "needs_input":
                meta.pop("threadId")
                meta["io.modelcontextprotocol/clientInfo.name"] = meta.pop("io.modelcontextprotocol/clientInfo")["name"]
            args = {"session": "worker"} if expected else {"name": "worker"}
            receipt = (await client.call_tool("assign", {"text": text, **args}, meta=meta)).data
            assert receipt["state"] == "queued" and "You will get a Codex message" in receipt["message"]
            job = await until(partial(call, client, "result", job=receipt["id"]),
                              lambda row, state=state: row["state"] == state)
            expected[thread] = (f'Worker-hub session "worker" ({job["session"]}) is {state}. '
                                "Call worker-hub result for this session.")
    queued = [json.loads(line) for line in (fake_codex / "queue.jsonl").read_text().splitlines()]
    assert len(queued) == 3 and {row["thread"]: row["message"] for row in queued} == expected


async def test_codex_skips_ineligible_notifications(tmp_path, fake_codex):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        task = await call_tool_task(client, "assign", {"name": "task", "text": "task result"}, meta=codex_meta())
        assert (await task.result()).data["state"] == "done"
    async with Client(app, mode="legacy") as client:
        for name, meta in (("exec", codex_meta(trigger="exec")), ("other-client", codex_meta(client="other")),
                           ("missing-thread", codex_meta(thread=None)), ("missing-trigger", codex_meta(trigger=None))):
            receipt = (await client.call_tool("assign", {"name": name, "text": "done"}, meta=meta)).data
            assert "Check list and result" in receipt["message"]
        running = (await client.call_tool("assign", {"name": "interrupted", "text": "slow"}, meta=codex_meta())).data
        try:
            await until(partial(call, client, "result", job=running["id"]), lambda row: row["state"] == "running")
        finally:
            await call(client, "interrupt", session=running["session"])
        await until(partial(call, client, "result", job=running["id"]), lambda row: row["state"] == "interrupted")
    assert not (fake_codex / "queue.jsonl").exists()


@pytest.mark.parametrize(("mode", "error"), [("fail", "exited with status 1"), ("hang", "timed out")])
async def test_codex_queue_failure_keeps_job_done(tmp_path, fake_codex, monkeypatch, mode, error):
    monkeypatch.setattr(notifications, "QUEUE_TIMEOUT", 2)
    (fake_codex / f"queue-{mode}").touch()
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app, mode="legacy") as client:
        receipt = (await client.call_tool("assign", {"name": "worker", "text": "completed"}, meta=codex_meta())).data
        followup = await call(client, "assign", session="worker", text="next turn")
        await until(partial(call, client, "result", job=followup["id"]), lambda row: row["state"] == "done")

        async def errors():
            transcript = await call(client, "transcript", session="worker", job=receipt["id"])
            return [event["error"] for event in transcript["events"] if event["kind"] == "notification_error"]

        if mode == "hang":
            assert await errors() == []
        assert await until(errors) == [f"codex queue {error}"]
        job = await call(client, "result", job=receipt["id"])
        assert job["state"] == "done" and job["result"] == "echo: completed" and job["error"] is None
    assert len((fake_codex / "queue.jsonl").read_text().splitlines()) == 1


def test_questions_heading_ignores_code_examples():
    example = "```markdown\n## Questions for the lead\n- In the example?\n```\n"
    assert final_questions(example) is None
    assert final_questions(example + "\n**Questions for the lead:**\n\n- A real question?") == ["A real question?"]


async def test_codex_session_lifecycle(tmp_path, fake_codex):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        assert {tool.name for tool in await client.list_tools()} == {
            "assign", "steer", "interrupt", "list", "result", "transcript",
            "archive", "unarchive", "delete", "prune", "catalog",
        }
        catalog = await call(client, "catalog")
        entry = catalog["runtimes"]["codex"]
        assert set(entry["models"]) == {"fake-model", "other"}
        assert entry["models"]["fake-model"]["default"]
        assert entry["models"]["fake-model"]["efforts"] == ["low", "high"]
        assert set(entry["supports"]) == {"steer", "interrupt", "archive", "delete"} and not entry["unsupported"]
        first = await (await call_tool_task(client, "assign", {"text": "first\nmessage", "name": "worker"})).result()
        first = first.data
        sid = first["session"]
        vendor, = fake_codex.iterdir()
        assert first["state"] == "done" and first["result"] == "echo: first\nmessage"
        assert json.loads(vendor.read_text())["settings"] == {
            "cwd": str(tmp_path.resolve()), "model": "fake-model", "config": {"model_reasoning_effort": "low"},
        }
        assert (await call(client, "result", job=first["id"])) == first
        page = await call(client, "transcript", session=sid, since=0, limit=2, job=first["id"])
        assert page["more"]
        assert [event["kind"] for event in page["events"]] == ["user_message", "agent_message"]
        page = await call(client, "transcript", session="worker", since=page["next"], job=first["id"])
        command, change, reply = page["events"]
        assert command["command"] == "echo hi" and command["exit_code"] == 7
        assert change["changes"] == [{"path": "report.txt", "kind": "add"}]
        assert reply["text"] == first["result"] and not page["more"]
        assert (await call(client, "archive", session="worker"))["method"] == "archive"
        assert json.loads(vendor.read_text())["archived"]
        assert await call(client, "list") == []
        assert (await call(client, "list", archived=True))[0]["id"] == sid
        assert (await call(client, "unarchive", session=sid))["method"] == "unarchive"
        assert not json.loads(vendor.read_text())["archived"]
        await call(client, "archive", session=sid)
        second = await assign_task(client, session="worker", text="continue")
        assert second["session"] == sid and second["result"] == "echo: continue"
        assert not json.loads(vendor.read_text())["archived"]
        assert (await call(client, "result", session=sid))["jobs"] == [first["id"], second["id"]]
        assert (await call(client, "prune", older_than=1e-9))["archived"] == [sid]
        assert vendor.exists() and json.loads(vendor.read_text())["archived"]
        assert (await call(client, "delete", session=sid))["method"] == "delete"
        assert not vendor.exists()
        assert await call(client, "list", archived=True) == []


async def test_codex_requests_errors_and_restart(tmp_path):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        asked = await assign_task(client, name="worker", text="request item/tool/requestUserInput")
        assert asked["state"] == "needs_input" and asked["questions"] == ["Which format?", "Where should it go?"]
        for method, expected in (
            ("item/commandExecution/requestApproval", "accepted"),
            ("item/fileChange/requestApproval", "accepted"),
            ("item/permissions/requestApproval", "unsupported request"),
        ):
            job = await assign_task(client, session="worker", text="request " + method)
            assert job["state"] == "done" and job["result"] == expected
        failed = await assign_task(client, session="worker", text="fail")
        assert failed["state"] == "failed" and failed["error"] == "verbatim vendor failure"
        disconnected = await assign_task(client, session="worker", text="disconnect")
        assert disconnected["state"] == "failed" and "app-server stopped" in disconnected["error"]
        resumed = await assign_task(client, session="worker", text="Markdown")
        assert resumed["state"] == "done" and resumed["result"] == "echo: Markdown"


async def test_codex_steer_and_taskstop_drops_only_its_job(tmp_path):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        running = await call_tool_task(client, "assign", {"text": "slow", "name": "worker"})
        await until(lambda: call(client, "list"), lambda rows: rows and rows[0]["state"] == "running")
        assert (await call(client, "steer", session="worker", text="more"))["method"] == "steer"
        queued = await call_tool_task(client, "assign", {"text": "drop", "session": "worker"})
        latest = await until(lambda: call(client, "result", session="worker"), lambda job: job["state"] == "queued")
        jid = latest["jobs"][0]
        await queued.cancel()
        assert (await call(client, "result", job=latest["id"]))["state"] == "interrupted"
        assert (await call(client, "result", job=jid))["state"] == "running"
        kept = await call_tool_task(client, "assign", {"text": "keep", "session": "worker"})
        await until(lambda: call(client, "result", session="worker"), lambda job: job["text"] == "keep")
        await running.cancel()
        assert (await kept.result()).data["result"] == "echo: keep"
        stopped = await call(client, "result", job=jid)
        assert stopped["state"] == "interrupted" and stopped["result"] == "echo: slow | more"


@pytest.mark.parametrize("operation", ["interrupt", "cancel"])
async def test_codex_stop_terminates_only_commands_started_in_that_turn(tmp_path, fake_codex, operation):
    app = build_server(home=tmp_path / "home", project=tmp_path)
    async with Client(app) as client:
        seed = await assign_task(client, name="worker", text="remember saved context")
        sid = seed["session"]
        await assign_task(client, session=sid, text="background-marker previous")
        other = await call_tool_task(client, "assign", {"name": "other", "text": "marker other"})
        running = await call_tool_task(client, "assign", {"session": sid, "text": "marker stopped"})
        try:
            await until(partial(call, client, "list"), lambda rows: any(
                row["name"] == "other" and row["last_message"] == "marker shell started" for row in rows
            ))
            job = await until(partial(call, client, "result", session=sid),
                              lambda row: row.get("latest_message") == "marker shell started")
            if operation == "interrupt":
                await call(client, "interrupt", session=sid)
            else:
                await running.cancel()
            await until(partial(call, client, "result", job=job["id"]), lambda row: row["state"] == "interrupted")
            assert (fake_codex / "terminated-shells").read_text().splitlines() == ["stopped"]
            (fake_codex / "release-shells").touch()

            async def other_shells_finished():
                return all((tmp_path / name).exists() for name in ("previous", "other"))

            await until(other_shells_finished)
            resumed = await assign_task(client, session=sid, text="recall")
            assert resumed["session"] == sid and resumed["result"] == "saved context"
            assert not (tmp_path / "stopped").exists()
            assert (await call(client, "result", session="other"))["state"] == "running"
        finally:
            await other.cancel()
            with suppress(ToolError, MCPError):
                await running.cancel()


async def test_only_one_runner_can_claim_an_idle_session(tmp_path):
    options = {"home": tmp_path / "home", "project": tmp_path, "owner": "shared"}
    async with (Client(build_server(**options), mode="legacy") as first,
                Client(build_server(**options), mode="legacy") as second):
        seed = await call(first, "assign", name="shared-session", text="remember session context")
        sid = seed["session"]
        await until(lambda: call(second, "result", job=seed["id"]), lambda job: job["state"] == "done")
        claims = await asyncio.gather(*(call(client, "assign", session=sid, text="slow")
                                        for client in (first, second)), return_exceptions=True)
        try:
            assert sum(isinstance(claim, dict) for claim in claims) == 1
            if isinstance(claims[0], dict):
                runner, observer = first, second
                accepted, rejected = claims
            else:
                runner, observer = second, first
                rejected, accepted = claims
            assert isinstance(rejected, ToolError) and "Another worker-hub process" in str(rejected)
            await until(lambda: call(observer, "result", job=accepted["id"]), lambda job: job["state"] == "running")
            for op, args in (("steer", {"text": "change"}), ("interrupt", {}), ("assign", {"text": "next"})):
                with pytest.raises(ToolError, match="Another worker-hub process runs this session"):
                    await call(observer, op, session=sid, **args)
            assert (await call(observer, "list"))[0]["unfinished_jobs"][0]["id"] == accepted["id"]
            assert (await call(observer, "transcript", session=sid, job=accepted["id"]))["events"]
            await call(runner, "interrupt", session=sid)
            await until(lambda: call(observer, "result", job=accepted["id"]),
                        lambda job: job["state"] == "interrupted")
            followup = await call(observer, "assign", session=sid, text="recall")
            answer = await until(lambda: call(observer, "result", job=followup["id"]),
                                 lambda job: job["state"] == "done")
            assert answer["result"] == "session context"
        finally:
            for client, claim in zip((first, second), claims, strict=True):
                if isinstance(claim, dict):
                    await until(partial(call, client, "result", job=claim["id"]), lambda job: job["state"] != "queued")
                    with suppress(ToolError):
                        await call(client, "interrupt", session=sid)


async def test_checkout_stdio_entry_point(tmp_path, stdio_env):
    project = tmp_path / "project"
    project.mkdir()
    transport = StdioTransport(
        sys.executable, ["-m", "hub.server"], cwd=str(Path(__file__).resolve().parents[1]), keep_alive=False,
        env=stdio_env | {key: os.environ[key] for key in ("CODEX_BIN", "FAKE_CODEX_STATE")} | {
            "WORKER_HUB_PROJECT": str(project), "WORKER_HUB_OWNER": "stdio-owner",
            "CLAUDE_CODE_HOST_SESSION_ID": "fallback-owner",
        },
    )
    async with Client(transport, timeout=10) as client:
        task = await call_tool_task(client, "assign", {"name": "stdio", "text": "slow"})
        rows = await until(lambda: call(client, "list"), lambda rows: rows and rows[0]["state"] == "running")
        assert rows[0]["owner"] == "stdio-owner" and rows[0]["folder"] == str(project)
        await task.cancel()
        assert (await task.status()).status == "cancelled"
    assert (tmp_path / "state" / "hub.db").is_file()


async def test_recursion_guard_in_grandchild_without_flag(tmp_path, stdio_env):
    transport = StdioTransport(
        sys.executable, ["-m", "hub.server"], cwd=str(Path(__file__).resolve().parents[1]), keep_alive=False,
        env=stdio_env | {key: os.environ[key] for key in ("CODEX_BIN", "FAKE_CODEX_STATE")} | {
            "WORKER_HUB_PROJECT": str(tmp_path),
        },
    )
    async with Client(transport, timeout=15) as client:
        job = await assign_task(client, name="recursion", text="check grandchild")
        assert job["state"] == "done", job
        nested = json.loads(job["result"])
        assert nested["tools"] == []
        assert "another worker-hub server is an ancestor" in nested["instructions"]


async def test_stdio_roots_and_working_directory(tmp_path, stdio_env):
    project, cwd = tmp_path / "client root", tmp_path / "working dir"
    project.mkdir()
    cwd.mkdir()
    transport = StdioTransport(
        sys.executable, ["-m", "hub.server"], cwd=str(cwd), keep_alive=False,
        env=stdio_env | {key: os.environ[key] for key in ("CODEX_BIN", "FAKE_CODEX_STATE")} | {
            "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
        },
    )
    async with Client(transport, mode="legacy", roots=[project.as_uri()], timeout=10) as client:
        assert (await call(client, "catalog"))["default_folder"] == str(project)
        client.set_roots([])
        assert (await call(client, "catalog"))["default_folder"] == str(cwd)


async def test_stdio_restart_takes_over_inactive_sessions(tmp_path, stdio_env, monkeypatch):
    for key in ("WORKER_HUB_OWNER", "CLAUDE_CODE_HOST_SESSION_ID", "WORKER_HUB_PROJECT"):
        monkeypatch.delenv(key, raising=False)
    project, other, folder = [tmp_path / name for name in ("project", "other", "worker-folder")]
    for path in (project, other, folder):
        path.mkdir()

    def connect():
        transport = StdioTransport(
            sys.executable, ["-m", "hub.server"], cwd=str(Path(__file__).resolve().parents[1]), keep_alive=False,
            env=stdio_env | {key: os.environ[key] for key in ("CODEX_BIN", "FAKE_CODEX_STATE")},
        )
        return Client(transport, mode="legacy", roots=[project.as_uri()], timeout=10)

    async def finished(client, **args):
        job = await call(client, "assign", **args)
        return await until(partial(call, client, "result", job=job["id"]), lambda row: row["state"] == "done")

    async with connect() as current:
        async with connect() as previous:
            by_id = await finished(previous, name="by-id", text="remember context by id", folder=str(folder))
            by_name = await finished(previous, name="by-name", text="remember context by name")
            collision = await finished(previous, name="same-name", text="old worker")
            previous.set_roots([other.as_uri()])
            elsewhere = await finished(previous, name="elsewhere", text="other project")
            old_owner, = {row["owner"] for row in await call(previous, "list")}
            assert await call(current, "list") == []
            with pytest.raises(ToolError, match="another active main session.*read-only"):
                await call(current, "assign", session=by_id["session"], text="recall")
            own = await finished(current, name="same-name", text="current worker")
            rows = await call(current, "list")
            assert [row["id"] for row in rows] == [own["session"]]
            owner = rows[0]["owner"]
            assert owner != old_owner

        rows = {row["id"]: row for row in await call(current, "list")}
        assert set(rows) == {job["session"] for job in (by_id, by_name, collision, own)}
        assert all(not rows[job["session"]]["owner_active"] for job in (by_id, by_name, collision))
        assert set(rows) | {elsewhere["session"]} == {row["id"] for row in await call(current, "list", all=True)}
        assert (await call(current, "result", session="by-name"))["id"] == by_name["id"]
        assert (await call(current, "transcript", session="by-name"))["events"]
        with pytest.raises(ToolError, match="unknown session: elsewhere"):
            await call(current, "assign", session="elsewhere", text="recall")
        assert (await call(current, "result", session="same-name"))["id"] == own["id"]
        with pytest.raises(ToolError, match="already own a session named 'same-name'"):
            await call(current, "assign", session=collision["session"], text="recall")
        for op, extra in (("steer", {"text": "change"}), ("interrupt", {})):
            with pytest.raises(ToolError, match="another main session.*read-only"):
                await call(current, op, session=by_id["session"], **extra)

        for path, contents, error in (
            (project, "disabled: [codex]", "codex is disabled"),
            (folder, "disabled: [codex]", "codex is disabled"),
            (project, "disabled: [", "Invalid project settings"),
            (folder, "disabled: [", "Invalid project settings"),
        ):
            settings_file = path / ".worker-hub.yaml"
            settings_file.write_text(contents)
            try:
                with pytest.raises(ToolError, match=error):
                    await call(current, "assign", session=by_id["session"], text="recall")
            finally:
                settings_file.unlink()
        with pytest.raises(ToolError, match="A follow-up keeps"):
            await call(current, "assign", session=by_id["session"], text="recall", effort="high")
        assert {row["id"]: row for row in await call(current, "list")} == rows

        for seed, ref, answer in ((by_id, by_id["session"], "context by id"), (by_name, "by-name", "context by name")):
            followup = await finished(current, session=ref, text="recall")
            assert followup["session"] == seed["session"] and followup["result"] == answer
            adopted = next(row for row in await call(current, "list") if row["id"] == seed["session"])
            assert adopted["owner"] == owner and adopted["owner_active"]


@asynccontextmanager
async def plain_stdio_server(project, owner, stdio_env):
    child = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "hub.server", cwd=Path(__file__).resolve().parents[1],
        env={**os.environ, **stdio_env, "WORKER_HUB_PROJECT": project, "WORKER_HUB_OWNER": owner},
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    ids = count(2)

    async def send(method, params=None, **fields):
        message = {"jsonrpc": "2.0", "method": method, "params": params or {}, **fields}
        child.stdin.write((json.dumps(message) + "\n").encode())
        await child.stdin.drain()

    async def submit(*, meta=None, **arguments):
        rid = next(ids)
        params = {"name": "assign", "arguments": arguments}
        if meta:
            params["_meta"] = meta
        await send("tools/call", params, id=rid)
        reply = json.loads(await child.stdout.readline())
        assert reply["id"] == rid and not reply["result"].get("isError"), reply
        return reply["result"]["structuredContent"]

    try:
        async with asyncio.timeout(12):
            await send("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                      "clientInfo": {"name": "offline-test", "version": "1"}}, id=1)
            assert "result" in json.loads(await child.stdout.readline())
            await send("notifications/initialized")
            yield child, submit
    finally:
        child.stdin.close()
        try:
            await asyncio.wait_for(child.wait(), 5)
        except TimeoutError:
            child.kill()
            await child.wait()


async def test_plain_assignment_and_notification_finish_after_stdio_eof(tmp_path, stdio_env, fake_codex):
    project, owner = str(tmp_path), "stdio-eof"
    gate = fake_codex / "finish-eof-test"
    notification_gate = fake_codex / "queue-hang"
    notification_gate.touch()
    async with plain_stdio_server(project, owner, stdio_env) as (child, submit):
        try:
            accepted = await submit(name="plain-eof", text="wait for EOF test", meta=codex_meta())
            assert accepted["name"] == "plain-eof" and accepted["state"] == "queued"
            observer = build_server(home=stdio_env["WORKER_HUB_HOME"], project=project, owner=owner)
            async with Client(observer) as client:
                await until(lambda: call(client, "list"), lambda rows: rows and rows[0]["state"] == "running")
                child.stdin.close()
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(child.wait(), 0.2)
                gate.touch()
                job = await until(partial(call, client, "result", job=accepted["id"]),
                                  lambda row: row["state"] == "done")
                assert job["result"] == "echo: wait for EOF test"
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(child.wait(), 0.2)
                notification_gate.unlink()
                assert await child.wait() == 0 and (fake_codex / "queue-finished").exists()
        finally:
            gate.touch()
            notification_gate.unlink(missing_ok=True)


async def test_dead_stdio_runner_preserves_context_and_live_runners(tmp_path, stdio_env, fake_codex):
    project, owner = str(tmp_path), "recover-owner"
    options = {"home": stdio_env["WORKER_HUB_HOME"], "project": project}
    same_runtime, other_runtime = FakeRuntime(), FakeRuntime()
    same = build_server([same_runtime], owner=owner, **options)
    other = build_server([other_runtime], owner="other-owner", **options)
    async with Client(same, mode="legacy") as sibling, Client(other, mode="legacy") as neighbour:
        try:
            alive = [
                await call(sibling, "assign", name="still-alive", text="wait"),
                await call(neighbour, "assign", name="still-alive", text="wait"),
            ]
            async with plain_stdio_server(project, owner, stdio_env) as (child, submit):
                seed = await submit(name="remembered", text="remember saved vendor context")
                await until(lambda: call(sibling, "result", job=seed["id"]), lambda job: job["state"] == "done")
                vendor, = fake_codex.iterdir()
                started = await submit(session=seed["session"], text="slow")
                queued = await submit(session=seed["session"], text="do not replay")
                await until(lambda: call(sibling, "result", job=started["id"]), lambda job: job["state"] == "running")
                assert (await call(neighbour, "result", job=queued["id"]))["state"] == "queued"
                for op, args in (("steer", {"text": "change"}), ("interrupt", {}), ("assign", {"text": "next"})):
                    with pytest.raises(ToolError, match="Another worker-hub process runs this session"):
                        await call(neighbour, op, session=seed["session"], **args)
                assert next(row["owner"] for row in await call(neighbour, "list", all=True)
                            if row["id"] == seed["session"]) == owner
                child.kill()
                await child.wait()

            async with Client(build_server(owner=owner, **options)) as replacement:
                for abandoned in (started, queued):
                    job = await call(replacement, "result", job=abandoned["id"])
                    assert job["state"] == "failed" and "server stopped" in job["error"]
                for active in alive:
                    job = await call(replacement, "result", job=active["id"])
                    assert job["state"] == "running" and job["error"] is None
                followed = await assign_task(replacement, session="remembered", text="recall")
                assert followed["session"] == seed["session"] and followed["result"] == "saved vendor context"
                assert list(fake_codex.iterdir()) == [vendor]
        finally:
            same_runtime.release.set()
            other_runtime.release.set()
