"""Schedule one turn per session and keep the MCP task's lifetime separate."""

import asyncio
import re
import sqlite3
from contextlib import suppress
from weakref import WeakValueDictionary

from fastmcp.exceptions import ToolError

from hub import QUESTION_HEADING
from hub.runtimes import unsupported


def final_questions(text):
    lines = iter(text.splitlines())
    fence = None
    for line in lines:
        line = line.strip()
        marker = re.match(r"`{3,}|~{3,}", line)
        if marker:
            if fence is None:
                fence = marker[0]
            elif line and set(line) == {fence[0]} and len(line) >= len(fence):
                fence = None
            continue
        title = re.sub(r"^#{1,6}\s+|\s+#+$", "", line).strip("*_: ")
        if not fence and title.casefold() == QUESTION_HEADING.casefold():
            break
    else:
        return None
    questions = []
    for line in lines:
        line = line.strip()
        if not line or (not questions and re.fullmatch(r"=+|-+", line)):
            continue
        match = re.fullmatch(r"(?:[-+*]|\d+[.)])\s+(.+)", line)
        if not match:
            break
        questions.append(match[1].strip())
    return questions


class Jobs:
    def __init__(self, store, runtimes):
        self.store, self.runtimes = store, runtimes
        self.tasks = {}
        self.locks = WeakValueDictionary()

    def submit(self, sid, runtime, text, new, *, takeover=False, notify=None):
        jid = self.store.enqueue(sid, text, new, takeover=takeover)
        loop = asyncio.get_running_loop()
        stop, ready = loop.create_future(), loop.create_future()
        lock = self.locks.setdefault(sid, asyncio.Lock())
        task = asyncio.create_task(self.run(jid, sid, runtime, text, stop, ready, lock, notify))
        self.tasks[jid] = task, stop, ready
        task.add_done_callback(lambda _: self.tasks.pop(jid, None))
        return jid, task

    def cancel(self, jid):
        job = self.store.one("SELECT session,state FROM jobs WHERE id=?", jid)
        if not job or jid not in self.tasks:
            return
        task, stop, _ = self.tasks[jid]
        if job["state"] == "queued":
            self.store.finish(jid, job["session"], "interrupted")
            task.cancel()
        elif job["state"] == "running":
            session = self.store.session(job["session"])
            if error := unsupported(self.runtimes[session["runtime"]], "interrupt"):
                raise ToolError(error)
            if not stop.done():
                stop.set_result(None)

    async def run(self, jid, sid, runtime, text, stop, ready, lock, notify):
        try:
            async with lock:
                if not self.store.start(jid):
                    return
                session = self.store.session(sid)
                await self.prepare(session, runtime, stop)
                answer, status = "", "interrupted"
                if not stop.done():
                    ready.set_result(session)
                    answer, status = await runtime.send(
                        session, text, lambda event: self.store.runtime_event(jid, event), stop,
                    )
                questions = final_questions(answer) if status == "completed" else None
                state = "interrupted" if status == "interrupted" else "needs_input" if questions is not None else "done"
                self.store.record_reply(jid, answer)
                self.store.finish(jid, sid, state, answer, questions=questions or [])
        except Exception as exc:
            state = "failed"
            self.store.finish(jid, sid, state, error=str(exc))
        finally:
            if not ready.done():
                ready.set_result(None)
        if notify and state in {"done", "needs_input", "failed"}:
            try:
                await notify(state)
            except (OSError, RuntimeError, ValueError) as exc:
                # The session can be deleted once the job has finished.
                with suppress(sqlite3.IntegrityError):
                    self.store.event(jid, {"kind": "notification_error", "error": str(exc)})

    async def prepare(self, session, runtime, stop):
        sid = session["id"]
        if session["archived"] and not stop.done():
            if session["vendor_id"] and "archive" in runtime.supports:
                await runtime.unarchive(session)
            self.store.db.execute("UPDATE sessions SET archived=0 WHERE id=?", (sid,))
            session["archived"] = 0
        if session["vendor_id"] or stop.done():
            return
        model, effort = session["model"], session["effort"]
        if model is None or effort is None:
            models = await runtime.models()
            if model is None:
                model = next((name for name, spec in models.items() if spec.get("default")), None)
            if effort is None:
                effort = models.get(model, {}).get("default_effort")
            self.store.db.execute("UPDATE sessions SET model=?,effort=? WHERE id=?", (model, effort, sid))
        if not stop.done():
            vendor = await runtime.open(session["folder"], model, effort)
            session.update(vendor_id=vendor, model=model, effort=effort)
            self.store.db.execute("UPDATE sessions SET vendor_id=? WHERE id=?", (vendor, sid))

    async def control(self, jid, runtime, op, text):
        task, stop, ready = self.tasks[jid]
        if op == "interrupt" and not ready.done():
            if not stop.done():
                stop.set_result(None)
        else:
            session = await asyncio.shield(ready)
            if session is None or task.done():
                raise ToolError("no running job")
            try:
                if op == "steer":
                    await runtime.steer(session, text)
                    self.store.event(jid, {"kind": "user_message", "text": text, "steered": True})
                else:
                    await runtime.interrupt(session)
            except Exception as exc:
                raise ToolError(str(exc)) from exc
        return {"job": jid, "method": op}

    async def close(self):
        # Stdio EOF ends tool calls but accepted jobs can still finish and write to SQLite.
        await asyncio.gather(*(task for task, _, _ in self.tasks.values()), return_exceptions=True)
        self.store.fail_runner(self.store.runner)
