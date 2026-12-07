from asyncio import Future
from collections.abc import Callable, Iterable
from typing import Protocol

OPERATIONS = frozenset({"steer", "interrupt", "archive", "unarchive", "delete"})


class Runtime(Protocol):
    name: str
    supports: set[str]  # "archive" covers both archive and unarchive.

    async def models(self) -> dict[str, dict]:
        """Map model IDs to efforts and a default flag."""

    async def open(self, cwd: str, model: str | None, effort: str | None) -> str: ...

    async def send(self, session: dict, text: str, on_event: Callable[[dict | None], None],
                   stop: Future[None]) -> tuple[str, str]:
        """Emit transcript events with a kind, or None for activity alone."""

    async def close(self) -> None: ...


def registry(runtimes: Iterable[Runtime] | None = None) -> dict[str, Runtime]:
    if runtimes is None:
        from hub.runtimes.antigravity import AntigravityRuntime
        from hub.runtimes.claude import ClaudeRuntime
        from hub.runtimes.codex import CodexRuntime

        runtimes = (CodexRuntime(), ClaudeRuntime(), AntigravityRuntime())
    return {runtime.name: runtime for runtime in runtimes}


def unsupported(runtime: Runtime, operation: str) -> str | None:
    if ("archive" if operation == "unarchive" else operation) in runtime.supports:
        return None
    advice = {
        "steer": "Send the message with assign to queue it after the running turn.",
        "interrupt": "The running turn cannot be stopped. Cancel the assign task to drop a queued job.",
        "archive": "The worker-hub record was hidden. The vendor session stays as it was.",
        "unarchive": "The worker-hub record was restored. The vendor session stays as it was.",
        "delete": "The worker-hub record was removed. The vendor session remains.",
    }
    return f"{runtime.name} does not support {operation}. {advice[operation]}"
