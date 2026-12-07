import asyncio
import json

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task

from hub.runtimes.antigravity import AntigravityRuntime
from hub.server import build_server
from tests.helpers import assign_task, call, until

pytestmark = pytest.mark.usefixtures("fake_agy")

FULL = ["low", "medium", "high", "xhigh"]
STANDARD = ["low", "medium", "high"]
EXPECTED_MODELS = {
    "default": {"efforts": FULL, "default": True},
    "gemini-4-neon": {"efforts": FULL, "default": False},
    "gemini-4-carbon": {"efforts": STANDARD, "default": False},
    "gemini-4-hydrogen": {"efforts": FULL, "default": False},
    "gemini-pro-orchestrator-neon": {"efforts": [], "default": False},
    "gemini-pro-orchestrator": {"efforts": [], "default": False},
    "gemini-pro-orchestrator-argon": {"efforts": [], "default": False},
    "claude-opus-5-5": {"efforts": STANDARD, "default": False},
    "claude-sonnet-5-5": {"efforts": STANDARD, "default": False},
}


async def test_antigravity_catalog_retries_and_caches(tmp_path, fake_agy):
    failure = fake_agy / "models-fail"
    failure.touch()
    runtime = AntigravityRuntime()
    assert await runtime.models() == {key: EXPECTED_MODELS[key] for key in ("default", "gemini-4-neon")}

    (fake_agy / "native-carbon").touch()
    try:
        await runtime.open(str(tmp_path), None, None)
        fallback = await runtime.models()
        assert fallback["default"] == {"efforts": STANDARD, "default": True}
        assert fallback["gemini-4-carbon"] == EXPECTED_MODELS["gemini-4-carbon"]
    finally:
        await runtime.close()

    failure.unlink()
    (fake_agy / "models-stderr").touch()
    expected = EXPECTED_MODELS | {"default": {"efforts": STANDARD, "default": True}}
    assert await asyncio.gather(runtime.models(), runtime.models()) == [expected, expected]
    assert await runtime.models() == expected
    assert (fake_agy / "models-calls").read_text().splitlines() == ["models"] * 3


async def test_antigravity_catalog_retries_after_timeout(fake_agy, monkeypatch):
    slow = fake_agy / "models-slow"
    slow.touch()
    runtime = AntigravityRuntime()
    with monkeypatch.context() as patch:
        patch.setattr("hub.runtimes.antigravity.MODELS_TIMEOUT", 0.2)
        assert await runtime.models() == {key: EXPECTED_MODELS[key] for key in ("default", "gemini-4-neon")}
    slow.unlink()
    assert await runtime.models() == EXPECTED_MODELS


async def test_antigravity_one_prompt_resume_and_delete(tmp_path, fake_agy):
    options = {"home": tmp_path / "home", "project": tmp_path}
    async with Client(build_server([AntigravityRuntime()], **options)) as client:
        info = (await call(client, "catalog"))["runtimes"]["antigravity"]
        assert info["supports"] == ["delete", "interrupt"]
        assert info["unsupported"] == ["archive", "steer", "unarchive"]
        assert info["models"] == EXPECTED_MODELS
        assert not list(fake_agy.glob("*.json"))
        first = await assign_task(
            client, name="worker", text="save native context", model="gemini-4-carbon", effort="low",
        )
        assert first["state"] == "done" and first["result"] == "echo: save native context", first
        events = (await call(client, "transcript", session="worker"))["events"]
        assert any(event.get("command") == "exit 7" and event["exit_code"] == 7 for event in events)
        assert any(event.get("changes") == [{"path": "proof.txt", "kind": "edit"}] for event in events)
        models = (await call(client, "catalog"))["runtimes"]["antigravity"]["models"]
        assert models == EXPECTED_MODELS
        assert (fake_agy / "models-calls").read_text().splitlines() == ["models"]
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
