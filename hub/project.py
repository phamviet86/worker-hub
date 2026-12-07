import asyncio
from contextvars import ContextVar
from pathlib import Path
from urllib.parse import unquote, urlparse

import yaml
from fastmcp.server.middleware import Middleware
from mcp.shared.exceptions import MCPError
from mcp.types import ListRootsRequest, ListRootsResult


class ProjectSettings(Middleware):
    def __init__(self, override, runtimes):
        self.override = Path(override).expanduser().resolve() if override else None
        self.runtimes = runtimes
        self.snapshot = ContextVar("project_settings", default=None)

    def current(self):
        if snapshot := self.snapshot.get():
            return snapshot
        project = self.override or Path.cwd().resolve()
        return project, settings(project, self.runtimes)

    async def project(self, ctx):
        if self.override:
            return self.override
        if ctx and ctx.request_context:
            session = ctx.session
            capabilities = session.client_capabilities
            if session.can_send_request and capabilities and capabilities.roots is not None:
                try:
                    async with asyncio.timeout(5):
                        roots = await session.send_request(ListRootsRequest(), ListRootsResult)
                    if roots.roots:
                        uri = urlparse(str(roots.roots[0].uri))
                        path = Path(unquote(uri.path))
                        if uri.scheme == "file" and uri.netloc in ("", "localhost") and path.is_absolute():
                            return path.resolve()
                except (MCPError, OSError, TimeoutError, ValueError):
                    pass
        return Path.cwd().resolve()

    async def on_call_tool(self, context, call_next):
        project = await self.project(context.fastmcp_context)
        token = self.snapshot.set((project, settings(project, self.runtimes)))
        try:
            return await call_next(context)
        finally:
            self.snapshot.reset(token)


def settings(project: Path, runtimes: dict) -> tuple[set[str], list[str], str | None]:
    path = project / ".worker-hub.yaml"
    try:
        data = yaml.safe_load(path.read_text())
        if data is None:
            data = {}
        names = data.get("disabled", []) if isinstance(data, dict) else None
        if not isinstance(names, list) or any(not isinstance(name, str) for name in names):
            raise ValueError("expected a mapping with disabled as a list of runtime names")
    except FileNotFoundError:
        return set(), [], None
    except (OSError, ValueError, yaml.YAMLError) as exc:
        error = f"Invalid project settings in {path}: {exc}"
        return set(), [error], error
    disabled = set(names)
    return disabled, [f"Unknown runtime in {path}: {name}" for name in sorted(disabled - runtimes.keys())], None
