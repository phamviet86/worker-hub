"""Opt-in end-to-end exercise with a real worker CLI."""

import asyncio
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_tasks import call_tool_task

from hub.runtimes.antigravity import AntigravityRuntime
from hub.runtimes.claude import ClaudeRuntime
from hub.runtimes.codex import CodexRuntime
from hub.server import build_server
from tests.helpers import assign_task, call

pytestmark = pytest.mark.live


@pytest.fixture
def live_project(runtime_type):
    root = Path(os.environ.get("LIVE_ROOT") or Path.home() / "Dev").expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    with (TemporaryDirectory(prefix=f"worker-hub-test-{runtime_type.name}-", dir=root) as directory,
          TemporaryDirectory(prefix="worker-hub-test-state-") as state):
        project = Path(directory)
        subprocess.run(["git", "init", str(project)], check=True)
        yield project, Path(state)


@pytest.mark.parametrize("runtime_type", [
    pytest.param(CodexRuntime, id="codex", marks=pytest.mark.skipif(
        os.environ.get("LIVE_RUNTIME") != "codex", reason="set LIVE_RUNTIME=codex",
    )),
    pytest.param(ClaudeRuntime, id="claude", marks=pytest.mark.skipif(
        os.environ.get("LIVE_RUNTIME") != "claude", reason="set LIVE_RUNTIME=claude",
    )),
    pytest.param(AntigravityRuntime, id="antigravity", marks=pytest.mark.skipif(
        os.environ.get("LIVE_RUNTIME") != "antigravity", reason="set LIVE_RUNTIME=antigravity",
    )),
])
async def test_worker_live(live_project, runtime_type):
    project, home = live_project
    runtime = runtime_type()
    options = {"project": project, "home": home}
    server = build_server([runtime], **options)
    async with Client(server, timeout=300) as client:
        first = await assign_task(
            client, name="live",
            text="Create proof.txt with the text WORKER_HUB_LIVE. Stage it and commit it with the message "
                 "'Verify worker-hub'. Use a one-command Git identity if needed. Reply when the commit exists.",
        )
        assert first["state"] == "done", first
        message = subprocess.check_output(["git", "-C", str(project), "log", "-1", "--format=%s"], text=True)
        assert message.strip() == "Verify worker-hub"
        sid = first["session"]

    runtime = runtime_type()
    async with Client(build_server([runtime], **options), timeout=300) as client:
        followup = await assign_task(client, session=sid, text="Reply with only the contents of proof.txt.")
        assert followup["state"] == "done" and "WORKER_HUB_LIVE" in followup["result"], followup
        asked = await assign_task(client, session=sid, text=(
            "Ask what output format to use. End your reply with a heading Questions for the lead "
            "and the list item '- Which output format should I use?'"))
        assert asked["state"] == "needs_input" and asked["questions"] == ["Which output format should I use?"], asked
        answered = await assign_task(client, session=sid, text="Use Markdown. Reply with FORMAT=MARKDOWN.")
        assert answered["state"] == "done" and "FORMAT=MARKDOWN" in answered["result"], answered

        for operation in ("steer", "interrupt"):
            if operation not in runtime.supports:
                continue
            task = await call_tool_task(client, "assign", {
                "session": sid, "text": "Run the shell command sleep 60, then reply with only SLEPT.",
            })
            async with asyncio.timeout(60):
                while not any(turn.ready.done() for turn in runtime.turns.values()):
                    await asyncio.sleep(0.05)
            args = {"text": "Reply with only STEERED when the shell command ends."} if operation == "steer" else {}
            assert (await call(client, operation, session=sid, **args))["method"] == operation
            result = (await task.result()).data
            if operation == "steer":
                assert result["state"] == "done" and "STEERED" in result["result"], result
            else:
                assert result["state"] == "interrupted", result

        for operation in ("archive", "unarchive"):
            if "archive" in runtime.supports:
                assert (await call(client, operation, session=sid))["method"] == operation
            else:
                with pytest.raises(ToolError, match=f"{runtime.name} does not support {operation}"):
                    await call(client, operation, session=sid)
            assert [row["id"] for row in await call(client, "list", archived=operation == "archive")] == [sid]
        assert (await call(client, "delete", session=sid))["method"] == "delete"
        assert not await call(client, "list") and not await call(client, "list", archived=True)
