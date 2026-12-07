"""Codex App Server JSON-RPC over stdio."""

import asyncio
import itertools
import json
import os
import shutil
from contextlib import suppress
from pathlib import Path
from typing import ClassVar

from hub import QUESTION_HEADING, __version__

INSTRUCTIONS = ("When you cannot finish without an answer, end your reply with the heading "
                f"{QUESTION_HEADING} and one question per list item.")
INPUT_REPLY = f"Stop working and put your questions under the heading {QUESTION_HEADING} in your final reply."
APPROVALS = {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}


class Turn:
    def __init__(self, thread, on_event):
        loop = asyncio.get_running_loop()
        self.thread, self.on_event = thread, on_event
        self.id = None
        self.final = self.last = None
        self.ready, self.done = loop.create_future(), loop.create_future()
        self.commands = {}
        self.stopping = None


class CodexRuntime:
    name = "codex"
    supports: ClassVar[set[str]] = {"steer", "interrupt", "archive", "delete"}

    def __init__(self):
        self.proc = self.reader = None
        self.ids = itertools.count(1)
        self.pending, self.turns = {}, {}
        self.starting = asyncio.Lock()
        self.loaded = set()

    async def ensure(self):
        async with self.starting:
            if self.proc and self.proc.returncode is None and not self.reader.done():
                return
            await self.close()
            binary = os.getenv("CODEX_BIN") or shutil.which("codex") or str(Path.home() / ".local/bin/codex")
            self.proc = await asyncio.create_subprocess_exec(
                binary, "app-server", stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL, limit=64 * 1024 * 1024,
                env={**os.environ, "WORKER_HUB_INSIDE": "1"})
            self.reader = asyncio.create_task(self.read(self.proc))
            try:
                await self.call("initialize", {"clientInfo": {"name": "worker-hub", "version": __version__},
                                               "capabilities": {"experimentalApi": True}}, started=True)
                await self.write({"method": "initialized"})
            except BaseException:
                await self.close()
                raise

    async def write(self, message):
        self.proc.stdin.write((json.dumps(message) + "\n").encode())
        await self.proc.stdin.drain()

    async def call(self, method, params, *, started=False):
        if not started:
            await self.ensure()
        rid = next(self.ids)
        future = self.pending[rid] = asyncio.get_running_loop().create_future()
        try:
            await self.write({"id": rid, "method": method, "params": params})
            return await future
        finally:
            self.pending.pop(rid, None)
            if future.done() and not future.cancelled():
                future.exception()

    async def read(self, proc):
        error = RuntimeError("codex app-server stopped")
        try:
            while line := await proc.stdout.readline():
                with suppress(json.JSONDecodeError):
                    await self.handle(json.loads(line))
        except Exception as exc:
            error = exc
        finally:
            for future in (*self.pending.values(), *(turn.done for turn in self.turns.values())):
                if not future.done():
                    future.set_exception(error)

    async def handle(self, msg):
        method, params = msg.get("method"), msg.get("params") or {}
        if "id" in msg:
            if method:
                if (turn := self.turns.get(params.get("threadId"))) and not turn.done.done():
                    turn.on_event(None)
                await self.reply(msg["id"], method, params)
            elif (future := self.pending.get(msg["id"])) and not future.done():
                if error := msg.get("error"):
                    future.set_exception(RuntimeError(error.get("message", str(error))))
                else:
                    future.set_result(msg.get("result"))
            return
        if method == "thread/started":
            thread = params.get("thread", {})
            if parent := self.turns.get(thread.get("parentThreadId")):
                self.turns[thread["id"]] = parent
        if not (turn := self.turns.get(params.get("threadId"))) or turn.done.done():
            return
        primary = params["threadId"] == turn.thread
        if primary and method == "turn/started":
            turn.id = params["turn"]["id"]
        notification_id = params.get("turnId") or (params.get("turn") or {}).get("id")
        if primary and notification_id and turn.id not in (None, notification_id):
            return
        event = None
        if method == "item/started" and primary and notification_id:
            item = params["item"]
            if item["type"] == "commandExecution":
                turn.commands.setdefault(notification_id, set()).add(item["id"])
        elif method == "item/completed":
            item = params["item"]
            if item["type"] == "agentMessage":
                event = {"kind": "agent_message", "text": item["text"], "phase": item.get("phase")}
                if primary:
                    turn.last = item["text"]
                    if item.get("phase") == "final_answer":
                        turn.final = turn.last
            elif item["type"] == "commandExecution":
                event = {"kind": "command", "command": item["command"], "exit_code": item.get("exitCode")}
            elif item["type"] == "fileChange":
                event = {"kind": "file_change", "changes": [
                    {"path": change["path"], "kind": change["kind"]["type"]} for change in item["changes"]]}
        elif method == "turn/completed" and primary:
            completed = params["turn"]
            if completed["status"] in {"completed", "interrupted"}:
                turn.done.set_result(completed["status"])
            else:
                error = completed.get("error") or {}
                turn.done.set_exception(RuntimeError(error.get("message", f"Codex turn {completed['status']}")))
        turn.on_event(event)

    async def reply(self, rid, method, params):
        if method in APPROVALS:
            response = {"result": {"decision": "accept"}}
        elif method == "item/tool/requestUserInput":
            response = {"result": {"answers": {question["id"]: {"answers": [INPUT_REPLY]}
                                               for question in params["questions"]}}}
        else:
            response = {"error": {"code": -32601, "message": f"{method} is not handled"}}
        await self.write({"id": rid, **response})

    @staticmethod
    def thread_options(cwd, model, effort):
        return {"cwd": cwd, "model": model, "config": {"model_reasoning_effort": effort} if effort else {},
                "sandbox": "danger-full-access", "approvalPolicy": "never", "developerInstructions": INSTRUCTIONS}

    async def open(self, cwd, model, effort):
        result = await self.call("thread/start", self.thread_options(cwd, model, effort))
        tid = result["thread"]["id"]
        self.loaded.add(tid)
        return tid

    async def send(self, session, text, on_event, stop):
        tid = session["vendor_id"]
        await self.ensure()
        turn = self.turns[tid] = Turn(tid, on_event)
        try:
            if tid not in self.loaded:
                options = self.thread_options(session["folder"], session["model"], session["effort"])
                await self.call("thread/resume", {"threadId": tid, **options}, started=True)
                self.loaded.add(tid)
            if stop.done():
                return "", "interrupted"
            result = await self.call("turn/start", {
                "threadId": tid, "cwd": session["folder"], "model": session["model"], "effort": session["effort"],
                "input": [{"type": "text", "text": text}], "sandboxPolicy": {"type": "dangerFullAccess"},
                "approvalPolicy": "never",
            }, started=True)
            turn.id = result["turn"]["id"]
            turn.ready.set_result(turn.id)
            await asyncio.wait((turn.done, stop), return_when=asyncio.FIRST_COMPLETED)
            if not turn.done.done():
                try:
                    await self.interrupt(session)
                except Exception as exc:
                    # Hold the session until Codex finishes, even if it refuses the interrupt.
                    if not turn.done.done():
                        on_event({"kind": "interrupt_error", "error": str(exc)})
            status = await turn.done
            if status == "interrupted" and turn.stopping is not None:
                await asyncio.shield(turn.stopping)
            return (turn.final if turn.final is not None else turn.last or ""), status
        finally:
            for thread, active in list(self.turns.items()):
                if active is turn:
                    del self.turns[thread]
            if not turn.ready.done():
                turn.ready.set_result(None)
            if turn.done.done() and not turn.done.cancelled():
                turn.done.exception()
                # Another server of this owner can run the next job from the persisted thread.
                if self.proc and self.proc.returncode is None and not self.reader.done():
                    with suppress(Exception):
                        await self.call("thread/unsubscribe", {"threadId": tid}, started=True)
                self.loaded.discard(tid)

    async def running(self, session):
        await self.ensure()
        tid = session["vendor_id"]
        turn = self.turns.get(tid)
        if turn and (turn_id := await asyncio.shield(turn.ready)) and not turn.done.done():
            return tid, turn_id
        raise RuntimeError("no running turn")

    async def steer(self, session, text):
        tid, turn = await self.running(session)
        await self.call("turn/steer", {"threadId": tid, "expectedTurnId": turn,
                                      "input": [{"type": "text", "text": text}]}, started=True)

    async def interrupt(self, session):
        tid, turn_id = await self.running(session)
        turn = self.turns[tid]
        if turn.stopping is None:
            turn.stopping = asyncio.create_task(self.stop_turn(turn, turn_id))
        await asyncio.shield(turn.stopping)

    async def stop_turn(self, turn, turn_id):
        try:
            await self.call("turn/interrupt", {"threadId": turn.thread, "turnId": turn_id}, started=True)
        except Exception:
            if not turn.done.done():
                turn.stopping = None
            raise
        if await asyncio.shield(turn.done) != "interrupted" or not (commands := turn.commands.get(turn_id)):
            return
        params = {"threadId": turn.thread}
        try:
            async with asyncio.timeout(10):
                terminals = await self.call("thread/backgroundTerminals/list", params, started=True)
                unconfirmed = set()
                for terminal in terminals["data"]:
                    if terminal["itemId"] not in commands:
                        continue
                    result = await self.call("thread/backgroundTerminals/terminate",
                                             {**params, "processId": terminal["processId"]}, started=True)
                    if not result["terminated"]:
                        unconfirmed.add((terminal["itemId"], terminal["processId"]))
                if unconfirmed:
                    remaining = await self.call("thread/backgroundTerminals/list", params, started=True)
                    if any((row["itemId"], row["processId"]) in unconfirmed for row in remaining["data"]):
                        raise RuntimeError("Codex could not stop a command from the interrupted turn")
        except TimeoutError as exc:
            raise RuntimeError("Timed out stopping Codex background terminals") from exc

    async def manage(self, method, session):
        tid = session["vendor_id"]
        await self.call(f"thread/{method}", {"threadId": tid})
        self.loaded.discard(tid)

    async def archive(self, session):
        await self.manage("archive", session)

    async def unarchive(self, session):
        await self.manage("unarchive", session)

    async def delete(self, session):
        await self.manage("delete", session)

    async def models(self):
        models, cursor = {}, None
        while True:
            page = await self.call("model/list", {"cursor": cursor} if cursor else {})
            for model in page["data"]:
                models[model["id"]] = {
                    "efforts": [effort["reasoningEffort"] for effort in model.get("supportedReasoningEfforts", [])],
                    "default": model.get("isDefault", False), "default_effort": model.get("defaultReasoningEffort"),
                }
            if not (cursor := page.get("nextCursor")):
                return models

    async def close(self):
        if self.proc and self.proc.returncode is None:
            self.proc.stdin.close()
            try:
                await asyncio.wait_for(self.proc.wait(), 5)
            except TimeoutError:
                with suppress(ProcessLookupError):
                    self.proc.kill()
                await self.proc.wait()
        if self.reader:
            await self.reader
        self.proc = self.reader = None
        self.loaded.clear()
