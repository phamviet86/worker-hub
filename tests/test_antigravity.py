import json

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task

from hub.runtimes.antigravity import AntigravityRuntime
from hub.server import build_server
from tests.helpers import assign_task, call, until

pytestmark = pytest.mark.usefixtures("fake_agy")


async def test_antigravity_one_prompt_resume_and_delete(tmp_path, fake_agy):
    options = {"home": tmp_path / "home", "project": tmp_path}
    async with Client(build_server([AntigravityRuntime()], **options)) as client:
        info = (await call(client, "catalog"))["runtimes"]["antigravity"]
        assert info["supports"] == ["delete", "interrupt"]
        assert info["unsupported"] == ["archive", "steer", "unarchive"]
        first = await assign_task(
            client, name="worker", text="save native context", model="gemini-4-carbon", effort="low",
        )
        assert first["state"] == "done" and first["result"] == "echo: save native context", first
        events = (await call(client, "transcript", session="worker"))["events"]
        assert any(event.get("command") == "exit 7" and event["exit_code"] == 7 for event in events)
        assert any(event.get("changes") == [{"path": "proof.txt", "kind": "edit"}] for event in events)
        models = (await call(client, "catalog"))["runtimes"]["antigravity"]["models"]
        assert models["gemini-4-carbon"]["efforts"] == ["low", "medium", "high"]
        assert models["default"]["efforts"] == ["low", "medium", "high", "xhigh"]
        with pytest.raises(ToolError, match="antigravity does not support archive"):
            await call(client, "archive", session="worker")
        assert (await call(client, "list", archived=True))[0]["id"] == first["session"]
    vendor, = fake_agy.glob("*.json")
    async with Client(build_server([AntigravityRuntime()], **options)) as client:
        with pytest.raises(ToolError, match="antigravity does not support unarchive"):
            await call(client, "unarchive", session="worker")
        second = await assign_task(client, session="worker", text="recall")
        assert second["session"] == first["session"] and second["result"] == "save native context", second
        assert json.loads(vendor.read_text())["history"] == ["save native context", "recall"]
        assert (await call(client, "delete", session="worker"))["method"] == "delete"
        assert not vendor.exists()


async def test_antigravity_interrupt_task_cancel_and_errors(tmp_path):
    app = build_server([AntigravityRuntime()], home=tmp_path / "state", project=tmp_path)
    async with Client(app) as client:
        first = await call_tool_task(client, "assign", {"name": "worker", "text": "slow"})
        await until(lambda: call(client, "result", session="worker"),
                    lambda job: job.get("latest_message") == "working")
        with pytest.raises(ToolError, match="antigravity does not support steer.*assign"):
            await call(client, "steer", session="worker", text="later")
        queued = await call_tool_task(client, "assign", {"session": "worker", "text": "question"})
        await until(lambda: call(client, "result", session="worker"), lambda job: job["state"] == "queued")
        await call(client, "interrupt", session="worker")
        assert (await first.result()).data["state"] == "interrupted"
        assert (await queued.result()).data["questions"] == ["Which format?"]
        running = await call_tool_task(client, "assign", {"session": "worker", "text": "slow"})
        stopped = await until(lambda: call(client, "result", session="worker"),
                              lambda job: job.get("latest_message") == "working")
        await running.cancel()
        await until(lambda: call(client, "result", job=stopped["id"]), lambda job: job["state"] == "interrupted")
        failed = await assign_task(client, session="worker", text="fail")
        assert failed["state"] == "failed" and failed["error"] == "verbatim Antigravity failure"
