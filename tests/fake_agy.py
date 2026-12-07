"""Native-session test double using the ACP stdio wire protocol."""

import json
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

EFFORTS = ["low", "medium", "high", "xhigh"]
MODELS = {
    "gemini-4-neon": EFFORTS,
    "gemini-4-carbon": EFFORTS[:3],
    "gemini-4-hydrogen": EFFORTS,
    "gemini-pro-orchestrator-neon": [],
    "gemini-pro-orchestrator": [],
    "gemini-pro-orchestrator-argon": [],
    "claude-opus-5-5": EFFORTS[:3],
    "claude-sonnet-5-5": EFFORTS[:3],
}


def emit(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def reply(request, **result):
    emit(id=request, result=result)


def update(sid, update_type, **fields):
    emit(method="session/update", params={"sessionId": sid, "update": {"sessionUpdate": update_type, **fields}})


def text(sid, value):
    update(sid, "agent_message_chunk", content={"type": "text", "text": value})


def config(settings):
    options = CONFIG.copy()
    if efforts := MODELS[settings["model"]]:
        options["thought_level"] = list(reversed(efforts))
    return [
        {"id": key, "name": key, "type": "select", "currentValue": settings[key],
         "options": [{"value": value, "name": value} for value in choices]}
        for key, choices in options.items()
    ]


def write(sid, saved):
    (root / f"{sid}.json").write_text(json.dumps(saved))


assert os.environ["WORKER_HUB_INSIDE"] == "1"
assert "GEMINI_API_KEY" not in os.environ
root = Path(os.environ["XDG_STATE_HOME"])
if sys.argv[1:] == ["models"]:
    with (root / "models-calls").open("a") as calls:
        calls.write("models\n")
    if (root / "models-fail").exists():
        sys.exit("failed to fetch models")
    if (root / "models-slow").exists():
        time.sleep(60)
    stream = sys.stderr if (root / "models-stderr").exists() else sys.stdout
    print("Fetching available models...", file=stream)
    for model, efforts in MODELS.items():
        for model_id in [f"{model}-{effort}" for effort in reversed(efforts)] or [model]:
            print(f"{model_id}\tModel {model_id}")
    sys.exit()

if sys.argv[1:4] == ["conversations", "clean", "-y"]:
    assert len(sys.argv) == 5
    target = root / f"{sys.argv[4]}.json"
    assert target.is_file() and not json.loads(target.read_text())["active"]
    target.unlink()
    sys.exit()

assert sys.argv[1:] == ["acp"]
CONFIG = {
    "mode": ["default", "accept-edits", "auto", "plan"],
    "model": list(MODELS),
}
sessions, permissions, prompts = {}, {}, {}
for line in sys.stdin:
    request = json.loads(line)
    method, params, rid = request.get("method"), request.get("params", {}), request.get("id")
    sid = params.get("sessionId")
    if method == "initialize":
        assert params["protocolVersion"] == 1
        assert not params["clientCapabilities"].get("terminal")
        reply(rid, protocolVersion=1, agentCapabilities={})
    elif method in {"session/new", "session/resume"}:
        assert set(params) == ({"cwd", "mcpServers", "sessionId"} if sid else {"cwd", "mcpServers"})
        assert params["mcpServers"] == []
        if sid:
            entry = json.loads((root / f"{sid}.json").read_text())
            assert not entry["active"] and params["cwd"] == entry["cwd"]
        else:
            sid = uuid4().hex
            model = "gemini-4-carbon" if (root / "native-carbon").exists() else "gemini-4-neon"
            entry = {"cwd": params["cwd"], "history": [],
                     "settings": {"mode": "default", "model": model, "thought_level": "medium"}}
        entry["active"] = True
        sessions[sid] = entry
        write(sid, entry)
        reply(rid, sessionId=sid, configOptions=config(entry["settings"]))
    elif method == "session/set_config_option":
        settings = sessions[sid]["settings"]
        key, value = params["configId"], params["value"]
        assert value in (MODELS[settings["model"]] if key == "thought_level" else CONFIG[key])
        settings[key] = value
        if key == "model":
            settings["thought_level"] = "medium"
        reply(rid, configOptions=config(settings))
    elif method == "session/prompt":
        entry = sessions[sid]
        assert entry["settings"]["mode"] == "auto"
        block, = params["prompt"]
        task, instruction = block["text"].rsplit("\n\n", 1)
        assert block["type"] == "text"
        assert instruction == (
            "If you cannot finish without an answer, ask under the heading Questions for the lead, "
            "one question per list item."
        )
        if task == "save native context":
            assert entry["settings"]["model"] == "gemini-4-carbon" and entry["settings"]["thought_level"] == "low"
        entry["history"].append(task)
        write(sid, entry)
        perm_id = f"permission-{rid}"
        permissions[perm_id] = sid, rid, task
        emit(id=perm_id, method="session/request_permission", params={
            "sessionId": sid, "toolCall": {"toolCallId": "work"}, "options": [
                {"optionId": "always", "name": "Always", "kind": "allow_always"},
                {"optionId": "once", "name": "Once", "kind": "allow_once"},
            ],
        })
    elif method is None:
        sid, rid, task = permissions.pop(rid)
        assert request["result"] == {"outcome": {"outcome": "selected", "optionId": "once"}}
        if task == "slow":
            prompts[sid] = rid
            text(sid, "working")
        elif task == "fail":
            emit(id=rid, error={"code": -32603, "message": "verbatim Antigravity failure"})
        elif task == "recall":
            text(sid, sessions[sid]["history"][0])
            reply(rid, stopReason="end_turn")
        elif task == "question":
            text(sid, "## Questions for the lead\n- Which format?")
            reply(rid, stopReason="end_turn")
        else:
            update(sid, "tool_call", toolCallId="command", title="run the command", kind="execute",
                   rawInput={"command": "exit 7"})
            update(sid, "tool_call_update", toolCallId="command", status="failed", rawOutput={"exitCode": 7})
            update(sid, "tool_call", toolCallId="file", title="edit a file", kind="edit",
                   locations=[{"path": "proof.txt"}])
            update(sid, "tool_call_update", toolCallId="file", status="completed")
            text(sid, "echo: ")
            text(sid, task)
            reply(rid, stopReason="end_turn")
    elif method == "session/cancel":
        assert rid is None
        reply(prompts.pop(sid), stopReason="cancelled")
    elif method == "session/close":
        assert sid not in prompts
        entry = sessions.pop(sid)
        entry["active"] = False
        write(sid, entry)
        reply(rid)
    else:
        raise AssertionError(f"unexpected ACP method {method}")
