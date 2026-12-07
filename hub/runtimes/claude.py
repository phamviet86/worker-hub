"""Claude Code worker via the Agent SDK streaming protocol."""

import asyncio
import os
import re
import shutil
from contextlib import aclosing, suppress
from pathlib import Path
from typing import ClassVar
from uuid import uuid4

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, delete_session, get_session_info
from claude_agent_sdk.types import (
    TERMINAL_TASK_STATUSES,
    AssistantMessage,
    ResultMessage,
    StreamEvent,
    SystemMessage,
    TaskNotificationMessage,
    TaskStartedMessage,
    TaskUpdatedMessage,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

from hub import QUESTION_HEADING

INSTRUCTIONS = ("When you cannot finish without an answer, end your reply with the heading "
                f"{QUESTION_HEADING} and one question per list item.")
ABORTED = {"aborted_streaming", "aborted_tools"}
FILE_TOOLS = {"Write", "Edit", "MultiEdit", "NotebookEdit"}
STOP_TIMEOUT = 10


class Turn:
    def __init__(self, stop):
        loop = asyncio.get_running_loop()
        self.ready, self.stopped = loop.create_future(), loop.create_future()
        self.stop = stop
        self.commands = asyncio.Lock()
        self.changed = asyncio.Event()
        self.prompt = str(uuid4())
        self.prompts = {self.prompt}
        self.steered = False
        self.foreground = object()
        self.background, self.task_ids, self.finished_tasks = set(), set(), set()
        self.last = ""
        self.client = self.reader = None

    async def query(self, text, *, steer=False):
        async def messages():
            yield {"type": "user", "uuid": self.prompt, "parent_tool_use_id": None,
                   "message": {"role": "user", "content": text},
                   **({"priority": "now", "origin": {"kind": "human"}} if steer else {})}

        await self.client.query(messages())


def transcript(message, tools):
    if isinstance(message, AssistantMessage):
        parts = []
        for block in message.content:
            if isinstance(block, TextBlock):
                parts.append(block.text)
            elif isinstance(block, ToolUseBlock) and block.name in FILE_TOOLS | {"Bash"}:
                tools[block.id] = block
        if parts:
            yield {"kind": "agent_message", "text": "\n".join(parts)}
    elif isinstance(message, UserMessage) and isinstance(message.content, list):
        metadata = message.tool_use_result
        for block in message.content:
            if not isinstance(block, ToolResultBlock) or not (tool := tools.pop(block.tool_use_id, None)):
                continue
            if tool.name == "Bash":
                yield {"kind": "command", "command": tool.input["command"],
                       "exit_code": exit_code(tool, block, metadata)}
            elif not block.is_error and (path := tool.input.get("file_path") or tool.input.get("notebook_path")):
                yield {"kind": "file_change", "changes": [{"path": path, "kind": tool.name.lower()}]}


def exit_code(tool, block, metadata):
    if isinstance(metadata, dict):
        code = metadata.get("exitCode", metadata.get("exit_code"))
        if type(code) is int:
            return code
    if block.is_error:
        for value in (metadata, block.content):
            if isinstance(value, str) and (match := re.match(r"^(?:Error: )?Exit code (-?\d+)\b", value)):
                return int(match[1])
    if block.is_error is False and not tool.input.get("run_in_background"):
        return 0
    return None


def track_background(turn, message, *, foreign):
    active = turn.background
    if isinstance(message, TaskStartedMessage):
        if not foreign and message.data.get("is_backgrounded") is not False and not message.data.get("ambient"):
            active.add(message.task_id)
    elif isinstance(message, (TaskNotificationMessage, TaskUpdatedMessage)):
        if message.status in TERMINAL_TASK_STATUSES:
            turn.finished_tasks.add(message.task_id)
    elif isinstance(message, SystemMessage) and message.subtype == "background_tasks_changed":
        tasks = message.data.get("tasks")
        if isinstance(tasks, list):
            for task in tasks:
                if isinstance(task, dict) and isinstance(task_id := task.get("task_id"), str):
                    if task.get("status") in TERMINAL_TASK_STATUSES:
                        turn.finished_tasks.add(task_id)
                    elif not foreign and not task.get("ambient"):
                        active.add(task_id)
    active.difference_update(turn.finished_tasks)
    turn.task_ids.update(active)


def prompt_ids(message):
    ids = set(message.user_message_uuids or ())
    if message.user_message_uuid:
        ids.add(message.user_message_uuid)
    return ids


def matches_background_origin(message, notification):
    origin = message.origin or {}
    run_id = origin.get("runId")
    return origin.get("kind") == "task-notification" and run_id and run_id == notification.data.get("run_id")


def background_answer(message, notification, text):
    if not (message.result and message.result.strip()):
        return False
    if message.origin:
        if message.origin.get("kind") != "task-notification":
            return False
        if message.origin.get("runId"):
            return matches_background_origin(message, notification)
    # Without a run ID, match the assistant text after the notification.
    return message.result.strip() == text.strip()


async def collect(turn, on_event):
    last, tools, fallback = (None, ""), {}, None
    active, deferred = turn.background, None
    assistant_prompt = notification = None
    background_text = ""
    foreign = False
    async with aclosing(turn.client.receive_messages()) as messages:
        while True:
            try:
                # After a steer, older CLIs can emit a result followed by a second answer.
                quiet = 5 if not turn.stop.done() and not active and fallback and fallback[0] == turn.prompt else None
                async with asyncio.timeout(quiet):
                    message = await anext(messages)
            except (StopAsyncIteration, TimeoutError):
                if not active and fallback and fallback[0] == turn.prompt:
                    return fallback[1], "completed"
                raise RuntimeError("Claude stopped before returning a result") from None

            turn.changed.set()
            track_background(turn, message, foreign=foreign)
            if isinstance(message, TaskNotificationMessage) and message.status in TERMINAL_TASK_STATUSES:
                foreign = message.task_id not in turn.task_ids
                assistant_prompt = None
                if not foreign:
                    notification = message
                    background_text = ""
            if isinstance(message, (AssistantMessage, StreamEvent)) and not message.parent_tool_use_id:
                if ids := prompt_ids(message):
                    assistant_prompt = turn.prompt if turn.prompt in ids else None
                    foreign = not (ids & turn.prompts)
                    notification = None
                if not foreign and turn.foreground is None:
                    turn.foreground = object()
            if not foreign:
                for event in list(transcript(message, tools)) or [None]:
                    if not turn.stop.done():
                        on_event(event)
                    if event and event["kind"] == "agent_message" and not message.parent_tool_use_id:
                        if assistant_prompt == turn.prompt and not turn.stop.done():
                            last = turn.prompt, event["text"]
                            turn.last = event["text"]
                        if notification is not None:
                            background_text = event["text"]
            if not isinstance(message, ResultMessage):
                continue
            assistant_prompt = None
            ids = prompt_ids(message)
            aborted = message.terminal_reason in ABORTED
            last_text = last[1] if last[0] == turn.prompt else ""
            matches_prompt = turn.prompt in ids
            follows_background = (not ids and deferred is not None and deferred[0] == turn.prompt
                                  and notification is not None and notification.task_id in deferred[1]
                                  and (not foreign or matches_background_origin(message, notification))
                                  and background_answer(message, notification, background_text))
            if turn.stop.done():
                notification_result = not ids and notification and matches_background_origin(message, notification)
                if matches_prompt or follows_background or notification_result or (
                    (aborted or message.subtype == "error_during_execution")
                    and (ids & turn.prompts or (not ids and not foreign))
                ):
                    turn.foreground = None
                continue
            if not (matches_prompt or follows_background) or (aborted and turn.steered):
                continue
            turn.foreground = None
            if message.is_error or aborted:
                raise RuntimeError(message.result or "\n".join(message.errors or []) or message.subtype)
            answer = message.result or last_text
            turn.last = answer
            if active:
                deferred = turn.prompt, active.copy()
                fallback = notification = None
                continue
            if turn.steered and matches_prompt and not message.result:
                fallback = turn.prompt, answer
                continue
            return answer, "completed"


async def stop_work(turn):
    foreground, requested = None, set()
    try:
        async with asyncio.timeout(STOP_TIMEOUT):
            while turn.foreground is not None or turn.background:
                turn.changed.clear()
                if turn.reader.done():
                    raise RuntimeError("Claude disconnected before confirming the job stopped")
                pending = turn.background - requested
                if turn.foreground is not None and turn.foreground is not foreground:
                    foreground = turn.foreground
                    await turn.client.interrupt()
                failures = {}
                for task_id in pending:
                    if task_id not in turn.background:
                        continue
                    requested.add(task_id)
                    try:
                        await turn.client.stop_task(task_id)
                    except Exception as exc:
                        failures[task_id] = exc
                if pending:
                    # Stopping a task can queue a notification that wakes another foreground turn.
                    foreground = turn.foreground
                    await turn.client.interrupt()
                    if unresolved := failures.keys() & turn.background:
                        raise failures[unresolved.pop()]
                if turn.foreground is not None or turn.background:
                    await turn.changed.wait()
    except TimeoutError as exc:
        raise RuntimeError("Claude did not confirm the job stopped") from exc


class ClaudeRuntime:
    name = "claude"
    supports: ClassVar[set[str]] = {"steer", "interrupt", "delete"}

    def __init__(self):
        self.turns = {}
        self.catalog = None
        self.catalog_lock = asyncio.Lock()

    @staticmethod
    def options(**params):
        binary = os.getenv("CLAUDE_BIN") or "claude"
        cli = shutil.which(binary)
        if not cli:
            raise FileNotFoundError(f"Claude executable not found: {binary}")
        return ClaudeAgentOptions(
            cli_path=Path(cli).absolute(), permission_mode="bypassPermissions", sandbox={"enabled": False},
            setting_sources=["user", "project", "local"], env={"WORKER_HUB_INSIDE": "1"},
            system_prompt={"type": "preset", "preset": "claude_code", "append": INSTRUCTIONS}, **params,
        )

    async def models(self):
        async with self.catalog_lock:
            if self.catalog is None:
                async with ClaudeSDKClient(self.options()) as client:
                    info = await client.get_server_info() or {}
                models = {row["value"]: {"efforts": row.get("supportedEffortLevels", []),
                                         "default": row["value"] == "default"}
                          for row in info.get("models", []) if row.get("value") and not row.get("disabled")}
                if not models:
                    models = {name: {"efforts": ["low", "medium", "high"], "default": name == "default"}
                              for name in ("default", "haiku", "sonnet", "opus")}
                models.setdefault("default", {"efforts": [], "default": True})
                self.catalog = models
            return self.catalog

    async def open(self, cwd, model, effort):
        return str(uuid4())

    async def send(self, session, text, on_event, stop):
        sid, folder = session["vendor_id"], session["folder"]
        turn = self.turns[sid] = Turn(stop)
        error = None
        try:
            saved = await asyncio.to_thread(get_session_info, sid, folder)
            options = self.options(
                cwd=folder, resume=sid if saved else None, session_id=None if saved else sid,
                model=session["model"] if session["model"] != "default" else None, effort=session["effort"],
                include_partial_messages=True,
            )
            async with ClaudeSDKClient(options) as turn.client:
                if stop.done():
                    return "", "interrupted"
                await turn.query(text)
                reader = turn.reader = asyncio.create_task(collect(turn, on_event))
                reader.add_done_callback(lambda _: turn.changed.set())
                turn.ready.set_result(True)
                try:
                    await asyncio.wait((reader, stop), return_when=asyncio.FIRST_COMPLETED)
                    if stop.done() and not reader.done():
                        async with turn.commands:
                            await stop_work(turn)
                        return turn.last, "interrupted"
                    return await reader
                finally:
                    if not reader.done():
                        reader.cancel()
                    await asyncio.gather(reader, return_exceptions=True)
        except Exception as exc:
            error = str(exc)
            raise
        finally:
            if not turn.ready.done():
                turn.ready.set_result(False)
            turn.stopped.set_result(error)
            self.turns.pop(sid, None)

    async def running(self, session):
        turn = self.turns.get(session["vendor_id"])
        if not turn or not await asyncio.shield(turn.ready) or turn.reader.done():
            raise RuntimeError("no running turn")
        return turn

    async def steer(self, session, text):
        turn = await self.running(session)
        async with turn.commands:
            if turn.reader.done() or turn.stop.done():
                raise RuntimeError("no running turn")
            original = turn.prompt, turn.steered, turn.foreground
            turn.prompt, turn.steered = str(uuid4()), True
            turn.foreground = object()
            turn.prompts.add(turn.prompt)
            try:
                await turn.query(text, steer=True)
            except BaseException:
                turn.prompts.remove(turn.prompt)
                turn.prompt, turn.steered, turn.foreground = original
                raise

    async def interrupt(self, session):
        turn = await self.running(session)
        if not turn.stop.done():
            turn.stop.set_result(None)
        if error := await asyncio.shield(turn.stopped):
            raise RuntimeError(error)

    async def delete(self, session):
        with suppress(FileNotFoundError):
            await asyncio.to_thread(delete_session, session["vendor_id"], session["folder"])

    async def close(self):
        """Each turn owns its SDK connection and closes it before returning."""
