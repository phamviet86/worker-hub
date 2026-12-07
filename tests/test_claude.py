import asyncio
from contextlib import suppress
from functools import partial

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task
from mcp.shared.exceptions import MCPError

from hub.runtimes import registry
from hub.runtimes.claude import ClaudeRuntime
from hub.server import build_server
from tests.helpers import assign_task, call, until

pytestmark = pytest.mark.usefixtures("fake_claude")


async def test_claude_catalog_resume_transcript_and_delete(tmp_path, fake_claude):
    options = {"home": tmp_path / "state", "project": tmp_path}
    assert list(registry()) == ["codex", "claude", "antigravity"]
    async with Client(build_server([ClaudeRuntime()], **options)) as client:
        info = (await call(client, "catalog"))["runtimes"]["claude"]
        assert info["supports"] == ["delete", "interrupt", "steer"]
        assert info["unsupported"] == ["archive", "unarchive"]
        assert info["models"] == {
            "default": {"default": True, "efforts": ["low", "high"]},
            "haiku": {"default": False, "efforts": ["low", "medium"]},
        }
        first = await assign_task(client, name="worker", text="saved context", model="haiku", effort="low")
        assert first["result"] == "echo: saved context"
    transcript, = fake_claude.glob("projects/*/*.jsonl")
    async with Client(build_server([ClaudeRuntime()], **options)) as client:
        recall = await assign_task(client, session="worker", text="recall")
        assert recall["session"] == first["session"] and recall["result"] == "saved context"
        job = await assign_task(client, session="worker", text="tools")
        assert job["result"] == "Tools finished."
        events = (await call(client, "transcript", session="worker", job=job["id"]))["events"]
        assert [(event["command"], event["exit_code"]) for event in events if event["kind"] == "command"] == [
            ("exit 7", 7), ("exit 9", 9),
        ]
        assert [{"kind": "write", "path": "report.txt"}] in [event.get("changes") for event in events]
        with pytest.raises(ToolError, match="claude does not support archive"):
            await call(client, "archive", session="worker")
        assert (await call(client, "list", archived=True))[0]["name"] == "worker"
        assert (await assign_task(client, session="worker", text="recall"))["result"] == "saved context"
        assert (await call(client, "delete", session="worker"))["method"] == "delete"
        assert not transcript.exists()


async def test_claude_steer_interrupt_and_task_cancel(tmp_path):
    app = build_server([ClaudeRuntime()], home=tmp_path / "state", project=tmp_path)
    async with Client(app) as client:
        first = {"name": "worker"}
        for operation in ("steer", "interrupt", "cancel"):
            task = await call_tool_task(client, "assign", {"text": "slow", **first})
            first = {"session": "worker"}
            running = await until(lambda: call(client, "result", session="worker"),
                                  lambda job: job.get("latest_message") == "working")
            if operation == "cancel":
                await task.cancel()
                result = await until(partial(call, client, "result", job=running["id"]),
                                     lambda job: job["state"] == "interrupted")
            else:
                extra = {"text": "new direction"} if operation == "steer" else {}
                await call(client, operation, session="worker", **extra)
                result = (await task.result()).data
            if operation == "steer":
                assert result["state"] == "done" and result["result"] == "steered: new direction"
            else:
                assert result["state"] == "interrupted"
        failed = await assign_task(client, session="worker", text="fail")
        assert failed["state"] == "failed" and failed["error"] == "verbatim Claude failure"
        question = await assign_task(client, session="worker", text="question")
        assert question["state"] == "needs_input" and question["questions"] == ["Which format?"]


async def test_claude_models_fall_back_to_aliases(fake_claude):
    (fake_claude / "empty-models").touch()
    models = await ClaudeRuntime().models()
    assert set(models) == {"default", "haiku", "sonnet", "opus"}
    assert models["default"]["default"] and "low" in models["haiku"]["efforts"]


@pytest.mark.parametrize("text", ["slow background", "slow background with origin"], ids=["no-origin", "run-id"])
async def test_claude_background_task_keeps_its_connection(tmp_path, fake_claude, text):
    app = build_server([ClaudeRuntime()], home=tmp_path / "state", project=tmp_path)
    async with Client(app) as client:
        try:
            task = await call_tool_task(client, "assign", {"name": "worker", "text": text})
            await until(lambda: call(client, "result", session="worker"),
                        lambda job: job.get("latest_message") == "working")
            await call(client, "steer", session="worker", text="finish and report")
            await until(lambda: call(client, "result", session="worker"),
                        lambda job: job.get("latest_message") == "still running")
            answer = asyncio.create_task(task.result())
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(answer), 0.2)
        finally:
            (fake_claude / "finish-background").touch()
        result = (await answer).data
        assert result["state"] == "done" and result["result"] == "real background answer"


async def test_claude_followup_ignores_leftover_results_and_can_be_interrupted(tmp_path):
    app = build_server([ClaudeRuntime()], home=tmp_path / "state", project=tmp_path)
    async with Client(app) as client:
        first = await assign_task(client, name="worker", text="first prompt")
        assert first["state"] == "done"
        task = await call_tool_task(client, "assign", {"session": "worker", "text": "slow after leftovers"})
        answer = asyncio.create_task(task.result())
        try:
            job = await until(lambda: call(client, "result", session="worker"),
                              lambda row: row.get("latest_message") == "new prompt still working")
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(answer), 0.2)
            assert (await call(client, "interrupt", session="worker"))["job"] == job["id"]
            interrupted = (await answer).data
            assert interrupted["state"] == "interrupted"
            assert interrupted["result"] == "new prompt still working"
        finally:
            if not answer.done():
                await task.cancel()
                answer.cancel()


@pytest.mark.parametrize("phase", ["foreground", "background"])
@pytest.mark.parametrize("operation", ["interrupt", "cancel"])
async def test_claude_stop_kills_shells_and_followup_ignores_old_notification(tmp_path, fake_claude, phase, operation):
    runtime = ClaudeRuntime()
    app = build_server([runtime], home=tmp_path / "state", project=tmp_path)
    async with Client(app) as client:
        task = await call_tool_task(client, "assign", {"name": "worker", "text": f"hold {phase}"})
        try:
            target = "foreground command running" if phase == "foreground" else "waiting for background tasks"

            async def ready_to_stop():
                for row in await call(client, "list"):
                    if row["last_message"] == target:
                        turn, = runtime.turns.values()
                        if (turn.foreground is not None) == (phase == "foreground"):
                            return row["unfinished_jobs"][0]["id"]
                return None

            job = await until(ready_to_stop)
            if operation == "cancel":
                await task.cancel()
                stopped = await until(partial(call, client, "result", job=job),
                                      lambda row: row["state"] not in {"queued", "running"})
            else:
                assert (await call(client, "interrupt", session="worker"))["job"] == job
                stopped = (await task.result()).data
            assert stopped["state"] == "interrupted"
            if phase == "foreground":
                assert (fake_claude / "foreground-stopped").is_file()
            else:
                assert (fake_claude / "stopped-background-a").is_file()
                assert (fake_claude / "stopped-background-b").is_file()
                assert (fake_claude / "cleared-followup").is_file()

            (fake_claude / "release-shells").touch()
            followup = await assign_task(client, session="worker", text="follow up after stop")
            assert followup["session"] == stopped["session"] and followup["state"] == "done"
            assert followup["result"] == "follow-up answer"
            events = (await call(client, "transcript", session="worker", job=followup["id"]))["events"]
            assert [event["text"] for event in events] == ["follow up after stop", "follow-up answer"]
            assert not any((tmp_path / name).exists()
                           for name in ("foreground", "background-a", "background-b", "old-followup"))
        finally:
            with suppress(ToolError, MCPError):
                await task.cancel()
