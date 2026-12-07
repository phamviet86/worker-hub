"""A Claude Code stream-json stand-in exercised by the real SDK."""

import atexit
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path


def emit(**message):
    print(json.dumps(message), flush=True)


def assistant(*blocks, prompt=None):
    emit(type="assistant", parent_tool_use_id=None, user_message_uuid=prompt,
         message={"model": "test-haiku", "content": blocks})


def result(prompt, text=None, error=False, subtype="success", **fields):
    emit(type="result", subtype=subtype, duration_ms=1, duration_api_ms=1, is_error=error,
         num_turns=1, session_id=session, user_message_uuids=[prompt] if prompt else [], result=text, **fields)


def start_shell(marker):
    command = ('i=0; while [ "$i" -lt 500 ]; do '
               'if [ -e "$1" ]; then printf ok > "$2"; exit; fi; sleep 0.02; i=$((i+1)); done')
    process = subprocess.Popen(
        ["/bin/sh", "-c", command, "marker-shell", str(root / "release-shells"), str(Path.cwd() / marker)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )
    shells[marker] = process


def stop_shell(marker):
    process = shells.pop(marker)
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def notify(task, status, run_id):
    emit(type="system", subtype="task_notification", task_id=task, status=status,
         output_file="", summary="Shell finished", uuid=f"notice-{task}", session_id=session, run_id=run_id)


@atexit.register
def close_shells():
    for marker in list(shells):
        stop_shell(marker)


shells = {}
if sys.argv[1:] == ["--version"]:
    print("2.1.337 (Claude Code)")
    sys.exit()

flags = dict(arg.split("=", 1) for arg in sys.argv if arg.startswith("--") and "=" in arg)
assert flags["--permission-mode"] == "bypassPermissions"
assert flags["--setting-sources"] == "user,project,local"
assert "Questions for the lead" in flags["--append-system-prompt"]
assert "--strict-mcp-config" not in sys.argv and "--system-prompt" not in flags
assert json.loads(sys.argv[sys.argv.index("--settings") + 1])["sandbox"]["enabled"] is False
assert os.environ["WORKER_HUB_INSIDE"] == "1"
session = flags.get("--resume") or flags.get("--session-id")
root = Path(os.environ["CLAUDE_CONFIG_DIR"])
project = root / "projects" / re.sub(r"[^a-zA-Z0-9]", "-", str(Path.cwd()))
history = project / f"{session}.jsonl"
assert not ("--resume" in flags and "--session-id" in flags)
assert history.exists() == ("--resume" in flags)
assert flags.get("--effort", "low") == "low"
pending = None
background = False
previous_prompt = None
queued_followup = False
for line in sys.stdin:
    message = json.loads(line)
    if message["type"] == "control_request":
        request = message["request"]
        op = request["subtype"]
        assert op in ("initialize", "interrupt", "stop_task")
        models = [{"value": "default", "supportedEffortLevels": ["low", "high"]},
                  {"value": "haiku", "supportedEffortLevels": ["low", "medium"]},
                  {"value": "hidden", "disabled": True}]
        response = {"models": [] if (root / "empty-models").exists() else models} if op == "initialize" else {}
        emit(type="control_response", response={
            "subtype": "success", "request_id": message["request_id"], "response": response,
        })
        if op == "interrupt":
            if "foreground" in shells:
                stop_shell("foreground")
                (root / "foreground-stopped").touch()
            if pending:
                if previous_prompt:
                    result(previous_prompt, "previous interruption", error=True, subtype="error_during_execution",
                           terminal_reason="aborted_streaming")
                result(pending, error=True, subtype="error_during_execution")
                pending = None
            elif queued_followup:
                queued_followup = False
                (root / "cleared-followup").touch()
        elif op == "stop_task":
            task = request["task_id"]
            stop_shell(task)
            (root / f"stopped-{task}").touch()
            # One CLI path reports only task_updated. The other sends a task_notification.
            if task == "background-a":
                emit(type="system", subtype="task_updated", task_id=task, patch={"status": "killed"},
                     session_id=session)
            else:
                notify(task, "stopped", "stopped-run")
            if not shells:
                queued_followup = True
        continue

    prompt = message["uuid"]
    text = message["message"]["content"]
    if message.get("priority") == "now":
        assert pending and message["origin"] == {"kind": "human"}
        result(pending, error=True, subtype="error_during_execution", terminal_reason="aborted_streaming")
        result(pending, "")
        if background:
            emit(type="system", subtype="task_started", task_id="shell", description="Bash moved to background",
                 uuid="started", session_id=session, task_type="local_bash")
            emit(type="system", subtype="background_tasks_changed",
                 tasks=[{"task_id": "shell", "task_type": "local_bash"}])
            assistant({"type": "text", "text": "still running"})
            result(prompt, "still running")
            deadline = time.monotonic() + 8
            while not (root / "finish-background").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            emit(type="system", subtype="task_notification", task_id="shell", status="completed",
                 output_file="", summary="Shell finished", uuid="finished", session_id=session, run_id="shell-run")
            result(None, "unrelated background answer", origin={"kind": "task-notification", "runId": "old-run"})
            result(None)
            assistant({"type": "text", "text": "real background answer"})
            origin = {"kind": "task-notification", "runId": "shell-run"} if background == "with origin" else None
            if origin:
                notify("older-shell", "stopped", "older-run")
                assistant({"type": "text", "text": "earlier stopped task"})
            result(None, "real background answer", origin=origin)
        else:
            assistant({"type": "text", "text": f"steered: {text}"})
            result(prompt, f"steered: {text}")
        pending = None
        continue

    if text in {"saved context", "recall"}:
        assert flags["--model"] == "haiku" and flags["--effort"] == "low"
    if text == "recall":
        assert "--resume" in flags
        saved = json.loads(history.read_text().splitlines()[0])["message"]["content"]
    project.mkdir(parents=True, exist_ok=True)
    if text == "slow after leftovers":
        assert "--resume" in flags
        previous_prompt = json.loads(history.read_text().splitlines()[-1])["uuid"]
    with history.open("a") as output:
        print(json.dumps({"type": "user", "message": {"role": "user", "content": text},
                          "uuid": prompt, "sessionId": session, "cwd": str(Path.cwd())}), file=output)
    if text in {"slow", "slow background", "slow background with origin"}:
        pending = prompt
        background = {"slow background": "without origin", "slow background with origin": "with origin"}.get(text)
        assistant({"type": "text", "text": "working"})
    elif text == "hold foreground":
        start_shell("foreground")
        pending = prompt
        assistant({"type": "text", "text": "foreground command running"}, prompt=prompt)
    elif text == "hold background":
        for task in ("background-a", "background-b"):
            start_shell(task)
        emit(type="system", subtype="task_started", task_id="background-a", description="Background shell",
             uuid="started-a", session_id=session, task_type="local_bash")
        emit(type="system", subtype="background_tasks_changed", tasks=[{"task_id": "background-b"}])
        assistant({"type": "text", "text": "waiting for background tasks"}, prompt=prompt)
        result(prompt, "waiting for background tasks")
    elif text == "follow up after stop":
        old_task = "background-b"
        assert flags.get("--resume") == session
        notify(old_task, "stopped", "stopped-run")
        emit(type="system", subtype="task_started", task_id="stale-continuation", description="Old background shell",
             uuid="stale-start", session_id=session, task_type="local_bash")
        assistant({"type": "text", "text": "old job must stay out of this transcript"})
        result(None, "old job must stay out of this transcript",
               origin={"kind": "task-notification", "runId": "stopped-run"})
        assistant({"type": "text", "text": "follow-up answer"}, prompt=prompt)
        result(prompt, "follow-up answer")
    elif text == "slow after leftovers":
        pending = prompt
        result(previous_prompt, "answer from the prior prompt")
        result(None, "unattributed answer")
        result(None)
        assistant({"type": "text", "text": "new prompt still working"}, prompt=prompt)
        result(None)
    elif text == "fail":
        result(prompt, "verbatim Claude failure", error=True)
    elif text == "recall":
        result(prompt, saved)
    elif text == "question":
        result(prompt, "## Questions for the lead\n- Which format?")
    elif text == "tools":
        for tool, params, error, metadata in (
            ("Bash", {"command": "exit 7"}, True, {"exitCode": 7}),
            ("Bash", {"command": "exit 9"}, True, "Error: Exit code 9"),
            ("Write", {"file_path": "report.txt"}, False, None),
        ):
            assistant({"type": "tool_use", "id": tool, "name": tool, "input": params})
            emit(type="user", message={"content": [{"type": "tool_result", "tool_use_id": tool, "is_error": error}]},
                 tool_use_result=metadata)
        assistant({"type": "text", "text": "Tools finished."})
        result(prompt, "Tools finished.")
    else:
        result(prompt, f"echo: {text}")

if queued_followup:
    (Path.cwd() / "old-followup").touch()
