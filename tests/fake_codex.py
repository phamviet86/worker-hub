"""Local app-server and queue stand-in. Thread files survive CLI restarts."""

import asyncio
import atexit
import json
import os
import signal
import subprocess
import sys
import time
from itertools import count
from pathlib import Path
from uuid import uuid4


def emit(**message):
    print(json.dumps(message), flush=True)


def reply(rid, **result):
    emit(id=rid, result=result)


def event(tid, method, **params):
    emit(method=method, params={"threadId": tid, **params})


def item(tid, kind, **fields):
    event(tid, "item/completed", turnId=turns[tid]["id"], item={"type": kind, **fields})


def finish(tid, status="completed", answer=None, error=None):
    turn = turns[tid]
    item(tid, "agentMessage", text=answer or "echo: " + turn["text"], phase="final_answer")
    event(tid, "turn/completed", turn={"id": turn["id"], "status": status, "error": error})
    del turns[tid]


def start_marker(tid, cwd, name):
    item_id = uuid4().hex
    process_id = str(next(process_ids))
    command = ('i=0; while [ "$i" -lt 500 ]; do '
               'if [ -e "$1" ]; then printf ok > "$2"; exit; fi; sleep 0.02; i=$((i+1)); done')
    process = subprocess.Popen(
        ["/bin/sh", "-c", command, "marker-shell", str(root / "release-shells"), str(Path(cwd) / name)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )
    terminals.setdefault(tid, {})[process_id] = (item_id, process, name)
    event(tid, "item/started", turnId=turns[tid]["id"],
          item={"type": "commandExecution", "id": item_id, "command": command, "status": "inProgress"})
    item(tid, "agentMessage", text="marker shell started", phase="commentary")


def stop_marker(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


@atexit.register
def clean_markers():
    for entries in terminals.values():
        for _, process, _ in entries.values():
            stop_marker(process)


async def nested_hub():
    from fastmcp import Client
    from fastmcp.client.transports import StdioTransport

    env = dict(os.environ)
    env.pop("WORKER_HUB_INSIDE")
    env["WORKER_HUB_HOME"] = str(root / "nested-state")
    parent = os.getppid()
    env["HUB_TEST_PROCESSES"] += (
        f"\n{os.getpid()} {parent} offline-codex-cli"
        f"\n{parent} {env['HUB_TEST_CLIENT_PID']} {sys.executable} -m hub.server"
    )
    transport = StdioTransport(sys.executable, ["-m", "hub.server"], env=env, keep_alive=False)
    async with Client(transport, mode="legacy", timeout=10) as client:
        return json.dumps({"tools": [tool.name for tool in await client.list_tools()],
                           "instructions": client.initialize_result.instructions})


root = Path(os.environ["FAKE_CODEX_STATE"])
terminals, process_ids = {}, count(1000)
if sys.argv[1:2] == ["queue"]:
    _, thread_flag, thread, message_flag, message = sys.argv[1:]
    assert thread_flag == "--thread" and message_flag == "--message"
    with (root / "queue.jsonl").open("a") as log:
        print(json.dumps({"thread": thread, "message": message}), file=log)
    if (root / "queue-hang").exists():
        deadline = time.monotonic() + 10
        while (root / "queue-hang").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
    if (root / "queue-fail").exists():
        sys.exit(1)
    (root / "queue-finished").touch()
    sys.exit()

assert sys.argv[1:] == ["app-server"]
assert os.environ.get("WORKER_HUB_INSIDE") == "1"
turns, requests = {}, {}
for line in sys.stdin:
    message = json.loads(line)
    method, rid, params = message.get("method"), message.get("id"), message.get("params", {})
    if rid is None:
        continue
    if not method:
        tid, request = requests.pop(rid)
        if request == "item/tool/requestUserInput":
            answers = message["result"]["answers"]
            assert "Questions for the lead" in answers["format"]["answers"][0]
            finish(tid, answer="### Questions for the lead\n\n- Which format?\n1. Where should it go?")
        elif request in {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}:
            assert message["result"] == {"decision": "accept"}
            finish(tid, answer="accepted")
        else:
            assert message["error"]["code"] == -32601
            finish(tid, answer="unsupported request")
        continue
    tid = params.get("threadId")
    if method == "initialize":
        assert params["clientInfo"]["name"] == "worker-hub"
        assert params["capabilities"]["experimentalApi"]
        reply(rid)
    elif method == "model/list":
        second = params.get("cursor") == "second"
        reply(rid, data=[{"id": "other" if second else "fake-model", "isDefault": not second,
                          "defaultReasoningEffort": "low", "supportedReasoningEfforts": [
                              {"reasoningEffort": "low"}, {"reasoningEffort": "high"}]}],
              nextCursor=None if second else "second")
    elif method in {"thread/start", "thread/resume"}:
        assert params["sandbox"] == "danger-full-access" and params["approvalPolicy"] == "never"
        instructions = params["developerInstructions"]
        assert "Questions for the lead" in instructions and "Git" not in instructions
        settings = {key: params[key] for key in ("cwd", "model", "config")}
        if tid:
            stored = json.loads((root / tid).read_text())
            assert settings == stored["settings"] and not stored["archived"]
        else:
            tid = uuid4().hex
            (root / tid).write_text(json.dumps({"settings": settings, "archived": False}))
        reply(rid, thread={"id": tid})
    elif method == "turn/start":
        stored = json.loads((root / tid).read_text())
        assert not stored["archived"]
        assert params["approvalPolicy"] == "never" and params["sandboxPolicy"] == {"type": "dangerFullAccess"}
        assert stored["settings"] == {"cwd": params["cwd"], "model": params["model"],
                                      "config": {"model_reasoning_effort": params["effort"]}}
        text = params["input"][0]["text"]
        turns[tid] = {"id": uuid4().hex, "text": text}
        reply(rid, turn={"id": turns[tid]["id"]})
        event(tid, "turn/started", turn={"id": turns[tid]["id"]})
        if text == "disconnect":
            break
        if text == "check grandchild":
            finish(tid, answer=asyncio.run(nested_hub()))
        elif text.startswith("remember "):
            stored["remembered"] = text.removeprefix("remember ")
            (root / tid).write_text(json.dumps(stored))
            finish(tid)
        elif text == "recall":
            finish(tid, answer=stored["remembered"])
        elif text.startswith(("marker ", "background-marker ")):
            kind, name = text.split()
            start_marker(tid, params["cwd"], name)
            if kind == "background-marker":
                finish(tid)
        elif text == "wait for EOF test":
            deadline = time.monotonic() + 10
            while not (root / "finish-eof-test").exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            finish(tid)
        elif text.startswith("request "):
            request = text.removeprefix("request ")
            req_id = uuid4().hex
            requests[req_id] = tid, request
            emit(id=req_id, method=request, params={"threadId": tid, "questions": [{"id": "format"}]})
        elif text == "fail":
            finish(tid, "failed", error={"message": "verbatim vendor failure"})
        elif not text.startswith("slow"):
            item(tid, "agentMessage", text="checking", phase="commentary")
            item(tid, "commandExecution", command="echo hi", exitCode=7)
            item(tid, "fileChange", changes=[{"path": "report.txt", "kind": {"type": "add"}}])
            finish(tid)
    elif method == "turn/steer":
        assert turns[tid]["id"] == params["expectedTurnId"]
        reply(rid)
        turns[tid]["text"] += " | " + params["input"][0]["text"]
    elif method == "turn/interrupt":
        assert turns[tid]["id"] == params["turnId"]
        finish(tid, "interrupted")  # The completion notification may beat the RPC response.
        reply(rid)
    elif method == "thread/backgroundTerminals/list":
        reply(rid, data=[{"itemId": item_id, "processId": process_id}
                         for process_id, (item_id, process, _) in terminals.get(tid, {}).items()
                         if process.poll() is None], nextCursor=None)
    elif method == "thread/backgroundTerminals/terminate":
        entry = terminals.get(tid, {}).pop(params["processId"], None)
        if entry:
            stop_marker(entry[1])
            with (root / "terminated-shells").open("a") as log:
                print(entry[2], file=log)
        reply(rid, terminated=entry is not None)
    elif method in {"thread/archive", "thread/unarchive"}:
        path = root / tid
        stored = json.loads(path.read_text())
        stored["archived"] = method == "thread/archive"
        path.write_text(json.dumps(stored))
        reply(rid)
    elif method == "thread/delete":
        (root / tid).unlink()
        reply(rid)
    elif method == "thread/unsubscribe":
        reply(rid, status="unsubscribed")
    else:
        emit(id=rid, error={"code": -32601, "message": f"unexpected method {method}"})
