"""Completion messages for an interactive Codex CLI main session."""

import asyncio
import json
import os
import shutil
from contextlib import suppress
from pathlib import Path

QUEUE_TIMEOUT = 5


def codex_thread(meta):
    client = meta.get("io.modelcontextprotocol/clientInfo")
    name = client.get("name") if isinstance(client, dict) else meta.get("io.modelcontextprotocol/clientInfo.name")
    turn = meta.get("x-codex-turn-metadata")
    if name != "codex-mcp-client" or not isinstance(turn, dict):
        return None
    trigger = turn.get("turn_trigger")
    thread = meta.get("threadId") or turn.get("thread_id")
    if isinstance(trigger, str) and trigger and trigger != "exec" and isinstance(thread, str) and thread.strip():
        return thread
    return None


async def queue_codex(thread, name, sid, state):
    message = f"Worker-hub session {json.dumps(name)} ({sid}) is {state}. Call worker-hub result for this session."
    binary = os.getenv("CODEX_BIN") or shutil.which("codex") or str(Path.home() / ".local/bin/codex")
    process = await asyncio.create_subprocess_exec(
        binary, "queue", "--thread", thread, "--message", message,
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        code = await asyncio.wait_for(process.wait(), QUEUE_TIMEOUT)
    except TimeoutError as exc:
        raise RuntimeError("codex queue timed out") from exc
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()
    if code:
        raise RuntimeError(f"codex queue exited with status {code}")
