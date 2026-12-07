"""Antigravity worker via the official agy ACP process."""

import asyncio
import os
import shutil
from contextlib import AsyncExitStack, suppress
from pathlib import Path
from typing import ClassVar

from acp import PROTOCOL_VERSION, RequestError, RequestPermissionResponse, default_environment, spawn_agent_process
from acp.connection import StreamDirection
from acp.schema import (
    AgentMessageChunk,
    AllowedOutcome,
    DeniedOutcome,
    SessionConfigOptionSelect,
    SessionConfigSelectGroup,
    TextContentBlock,
    ToolCallProgress,
    ToolCallStart,
)

from hub import QUESTION_HEADING

QUESTION_INSTRUCTION = (
    f"If you cannot finish without an answer, ask under the heading {QUESTION_HEADING}, one question per list item."
)
EFFORTS = ("low", "medium", "high", "xhigh")
MODELS_TIMEOUT = 5
NATIVE_ENV = {
    "LANG", "LANGUAGE", "TZ", "TMPDIR", "TEMP", "TMP",
    "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS", "DISPLAY", "WAYLAND_DISPLAY", "SSH_AUTH_SOCK", "GNUPGHOME",
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR",
}


def environment():
    return default_environment() | {key: value for key, value in os.environ.items()
                                    if key in NATIVE_ENV or key.startswith("LC_")} | {"WORKER_HUB_INSIDE": "1"}


def values(option):
    if option is None:
        return []
    return [entry.value for item in option.options
            for entry in (item.options if isinstance(item, SessionConfigSelectGroup) else [item])]


def select_options(response):
    return {item.id: item for item in response.config_options or [] if isinstance(item, SessionConfigOptionSelect)}


class Turn:
    def __init__(self, emit):
        self.emit = emit
        self.ready = asyncio.get_running_loop().create_future()
        self.chunks, self.tools = [], {}
        self.prompt = self.conn = None
        self.cancelled = False

    def event(self, update):
        if isinstance(update, AgentMessageChunk) and isinstance(update.content, TextContentBlock):
            text = update.content.text
            self.chunks.append(text)
            return {"kind": "agent_message", "text": text}
        if isinstance(update, (ToolCallStart, ToolCallProgress)):
            call = self.tools.setdefault(update.tool_call_id, {})
            call.update(update.model_dump(exclude_none=True))
            if call.get("status") in {"completed", "failed"}:
                self.tools.pop(update.tool_call_id)
                if call.get("kind") == "execute":
                    raw_input, output = call.get("raw_input"), call.get("raw_output")
                    command = raw_input.get("command") if isinstance(raw_input, dict) else None
                    code = output.get("exitCode", output.get("exit_code")) if isinstance(output, dict) else None
                    return {"kind": "command", "command": command or call.get("title"), "exit_code": code}
                if call.get("kind") in {"edit", "move", "delete"} and call["status"] == "completed":
                    paths = {location["path"] for location in call.get("locations", [])}
                    paths.update(block["path"] for block in call.get("content", []) if block["type"] == "diff")
                    if paths:
                        return {"kind": "file_change", "changes": [
                            {"path": path, "kind": call["kind"]} for path in sorted(paths)
                        ]}
        return None


class AntigravityRuntime:
    name = "antigravity"
    supports: ClassVar[set[str]] = {"interrupt", "delete"}

    def __init__(self):
        self.stack = AsyncExitStack()
        self.starting = asyncio.Lock()
        self.process = self.connection = None
        self.fresh, self.turns = {}, {}
        self.catalog = {name: {"efforts": list(EFFORTS), "default": name == "default"}
                        for name in ("default", "gemini-4-neon")}
        self.catalog_lock = asyncio.Lock()
        self.catalog_loaded = False

    @staticmethod
    def binary():
        name = os.getenv("AGY_BIN") or "agy"
        if not (binary := shutil.which(name)):
            raise FileNotFoundError(f"Antigravity executable not found: {name}")
        return str(Path(binary).absolute())

    async def models(self):
        async with self.catalog_lock:
            if self.catalog_loaded:
                return self.catalog
            try:
                process = await asyncio.create_subprocess_exec(
                    self.binary(), "models", env=environment(),
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
                )
                try:
                    stdout, _ = await asyncio.wait_for(process.communicate(), MODELS_TIMEOUT)
                finally:
                    if process.returncode is None:
                        with suppress(ProcessLookupError):
                            process.kill()
                        await process.communicate()
            except (OSError, TimeoutError):
                return self.catalog
            if process.returncode:
                return self.catalog

            models = {}
            for line in stdout.decode(errors="replace").splitlines():
                model, tab, label = line.partition("\t")
                if not (model and tab and label):
                    continue
                base, _, effort = model.rpartition("-")
                if effort in EFFORTS and base:
                    models.setdefault(base, set()).add(effort)
                else:
                    models.setdefault(model, set())
            if models:
                self.catalog = {"default": self.catalog["default"]} | {
                    model: {"efforts": [effort for effort in EFFORTS if effort in efforts], "default": False}
                    for model, efforts in models.items() if model != "default"
                }
                self.catalog_loaded = True
            return self.catalog

    async def connect(self):
        async with self.starting:
            if self.process is None or self.process.returncode is not None:
                await self.close()
                try:
                    self.connection, self.process = await self.stack.enter_async_context(spawn_agent_process(
                        self, self.binary(), "acp", env=environment(), observers=[self.observe],
                        transport_kwargs={"limit": 16 * 1024 * 1024, "stderr": asyncio.subprocess.DEVNULL},
                    ))
                    await self.connection.initialize(protocol_version=PROTOCOL_VERSION)
                except BaseException:
                    await self.close()
                    raise
            return self.connection

    def observe(self, event):
        message = event.message
        if event.direction == StreamDirection.OUTGOING and message.get("method") == "session/prompt":
            turn = self.turns.get(message["params"]["sessionId"])
            if turn and not turn.ready.done():
                turn.ready.set_result(None)

    async def session_update(self, session_id, update, **kwargs):
        if turn := self.turns.get(session_id):
            if turn.prompt is not None:
                turn.emit(turn.event(update))

    async def request_permission(self, session_id, tool_call, options, **kwargs):
        if choice := next((item for item in options if item.kind == "allow_once"), None):
            return RequestPermissionResponse(outcome=AllowedOutcome(option_id=choice.option_id))
        return RequestPermissionResponse(outcome=DeniedOutcome())

    async def open(self, cwd, model, effort):
        conn = await self.connect()
        created = await conn.new_session(cwd=cwd, mcp_servers=[])
        self.remember_models(select_options(created), native=True)
        self.fresh[created.session_id] = created
        return created.session_id

    def remember_models(self, options, *, native=False):
        model = options.get("model")
        if not (ids := values(model)):
            return
        efforts = values(options.get("thought_level"))
        efforts.sort(key=lambda effort: EFFORTS.index(effort) if effort in EFFORTS else len(EFFORTS))
        for key in ids:
            self.catalog.setdefault(key, {"efforts": [], "default": False})
        if model.current_value in ids and model.current_value != "default":
            self.catalog[model.current_value] = {"efforts": efforts, "default": False}
        if native:
            self.catalog["default"] = {"efforts": efforts, "default": True}

    async def configure(self, conn, sid, details, model, effort):
        options = select_options(details)
        mode = options.get("mode")
        available = values(mode) if mode else []
        if not mode and details.modes:
            available = [item.id for item in details.modes.available_modes]
        preferred = next((item for item in ("auto", "accept-edits") if item in available), None)
        if preferred and mode and preferred != mode.current_value:
            await conn.set_config_option(config_id="mode", session_id=sid, value=preferred)
        elif preferred and not mode and preferred != details.modes.current_mode_id:
            await conn.set_session_mode(session_id=sid, mode_id=preferred)
        model_option = options.get("model")
        if model and model != "default" and (not model_option or model != model_option.current_value):
            result = await conn.set_config_option(config_id="model", session_id=sid, value=model)
            options.update(select_options(result))
        self.remember_models(options)
        thought = options.get("thought_level")
        if effort and (not thought or effort != thought.current_value):
            await conn.set_config_option(config_id="thought_level", session_id=sid, value=effort)

    async def send(self, session, text, on_event, stop):
        sid = session["vendor_id"]
        turn = self.turns[sid] = Turn(on_event)
        opened = False
        try:
            conn = turn.conn = await self.connect()
            details = self.fresh.pop(sid, None)
            if details is None:
                details = await conn.resume_session(session_id=sid, cwd=session["folder"], mcp_servers=[])
            opened = True
            await self.configure(conn, sid, details, session["model"], session["effort"])
            if stop.done() or turn.cancelled:
                return "", "interrupted"
            turn.prompt = asyncio.create_task(conn.prompt(
                session_id=sid, prompt=[TextContentBlock(text=f"{text}\n\n{QUESTION_INSTRUCTION}")],
            ))
            await asyncio.wait((turn.prompt, stop), return_when=asyncio.FIRST_COMPLETED)
            if not turn.prompt.done():
                try:
                    await self.interrupt(session)
                except Exception as exc:
                    on_event({"kind": "interrupt_error", "error": str(exc)})
            try:
                result = await turn.prompt
            except RequestError as exc:
                if exc.code == -32800 and turn.cancelled:
                    return "".join(turn.chunks), "interrupted"
                raise
            answer = "".join(turn.chunks)
            if result.stop_reason == "cancelled":
                return answer, "interrupted"
            if result.stop_reason == "end_turn":
                return answer, "completed"
            raise RuntimeError(answer or result.stop_reason)
        finally:
            self.turns.pop(sid, None)
            if turn.prompt and not turn.prompt.done():
                turn.prompt.cancel()
                await asyncio.gather(turn.prompt, return_exceptions=True)
            if opened:
                with suppress(RequestError, OSError):
                    await conn.close_session(session_id=sid)

    async def interrupt(self, session):
        sid = session["vendor_id"]
        if not (turn := self.turns.get(sid)) or (turn.prompt and turn.prompt.done()):
            raise RuntimeError("no running turn")
        if not turn.cancelled:
            turn.cancelled = True
            if turn.prompt is not None:
                await asyncio.wait((turn.prompt, turn.ready), return_when=asyncio.FIRST_COMPLETED)
                if not turn.prompt.done():
                    try:
                        await turn.conn.cancel(session_id=sid)
                    except BaseException:
                        turn.cancelled = False
                        raise

    async def delete(self, session):
        sid = session["vendor_id"]
        if not sid or sid.startswith("-"):
            raise ValueError("invalid Antigravity conversation id")
        if sid in self.fresh:
            await (await self.connect()).close_session(session_id=sid)
            self.fresh.pop(sid, None)
        process = await asyncio.create_subprocess_exec(
            self.binary(), "conversations", "clean", "-y", sid, cwd=session["folder"], env=environment(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode:
            raise RuntimeError((stderr or stdout).decode(errors="replace").strip()
                               or f"agy conversations clean exited with status {process.returncode}")

    async def close(self):
        await self.stack.aclose()
        self.connection = self.process = None
        self.fresh.clear()
