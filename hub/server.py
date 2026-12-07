"""The worker-hub stdio MCP server."""

import asyncio
import fcntl
import os
import sqlite3
import time
from contextlib import ExitStack, asynccontextmanager, closing, nullcontext
from datetime import timedelta
from functools import partial
from pathlib import Path
from uuid import uuid4

from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context, get_task_scope
from mcp.shared.exceptions import MCPError
from mcp.types import INVALID_PARAMS

from hub import __version__
from hub.isolation import recursion_status
from hub.jobs import Jobs
from hub.notifications import codex_thread, queue_codex
from hub.project import ProjectSettings, settings
from hub.runtimes import OPERATIONS, registry, unsupported
from hub.store import BUSY, Store

PROCESS_OWNER = uuid4().hex
INSTRUCTIONS = (
    "Clients with MCP tasks notify the main session when an assignment finishes. "
    "Interactive Codex CLI assignments with a notification receipt get a message when the job ends. "
    "For other plain assignments, check list or result before relying on a job."
)


class AssignTasks(TasksExtension):
    async def _handle_cancel(self, ctx, params):
        self._check_task_request(ctx, params.task_id)
        app = self.server.app
        key = get_task_scope(), params.task_id
        if jid := app.assign_tasks.get(key):
            try:
                app.jobs.cancel(jid)
            except ToolError as exc:
                raise MCPError(INVALID_PARAMS, str(exc)) from exc
        app.cancelling.add(key)
        try:
            return await super()._handle_cancel(ctx, params)
        finally:
            app.cancelling.discard(key)


class Hub:
    def __init__(self, store, runtimes):
        self.store, self.runtimes = store, runtimes
        self.jobs, self.assign_tasks = Jobs(store, runtimes), {}
        self.cancelling = set()

    def session(self, ref, project=None):
        if row := self.store.session(ref):
            return row
        if project is not None:
            matches = [row for row in self.store.rows("SELECT * FROM sessions WHERE name=? AND project=?",
                                                      ref, str(project)) if not self.store.active(row["owner"])]
            if len(matches) == 1:
                return matches[0]
            if matches:
                raise ToolError(f"Session name {ref!r} is ambiguous. Pass the session ID.")
        raise ToolError(f"unknown session: {ref}")

    def own(self, row):
        if row["owner"] != self.store.owner:
            raise ToolError("This worker belongs to another main session and is read-only for this operation.")

    def require_local_runner(self, sid):
        self.store.recover()
        if self.store.one(f"SELECT id FROM jobs WHERE session=? AND runner!=? AND state IN {BUSY}",
                          sid, self.store.runner):
            raise ToolError("Another worker-hub process runs this session.")

    async def manage(self, sid, op, cutoff=None):
        lock = self.store.lock("session", sid)
        if not lock:
            if cutoff is not None:
                return None
            raise ToolError("session is being managed")
        with lock:
            row = self.store.session(sid)
            if cutoff is not None and (not row or row["archived"] or row["last_activity"] >= cutoff):
                return None
            if row is None:
                raise ToolError(f"unknown session: {sid}")
            owner_lock = nullcontext()
            if row["owner"] != self.store.owner:
                if op == "unarchive":
                    self.own(row)
                owner_lock = self.store.lock("owner", row["owner"])
                if not owner_lock:
                    if cutoff is not None:
                        return None
                    raise ToolError("This worker belongs to another active main session and is read-only.")
            with owner_lock:
                self.store.recover()
                if self.store.one(f"SELECT id FROM jobs WHERE session=? AND state IN {BUSY}", sid):
                    if cutoff is not None:
                        return None
                    raise ToolError("session has running or queued jobs")
                if cutoff is not None and self.session(sid)["last_activity"] >= cutoff:
                    return None
                runtime = self.runtimes[row["runtime"]]
                error = unsupported(runtime, op)
                changed = op == "delete" or bool(row["archived"]) != (op == "archive")
                if not error and changed and row["vendor_id"]:
                    try:
                        await getattr(runtime, op)(row)
                    except Exception as exc:
                        raise ToolError(str(exc)) from exc
                if op == "delete":
                    self.store.db.execute("DELETE FROM sessions WHERE id=?", (sid,))
                elif changed:
                    self.store.db.execute("UPDATE sessions SET archived=? WHERE id=?", (op == "archive", sid))
                if error and cutoff is None:
                    raise ToolError(error)
                return {"session": sid, "method": op, **({"warning": error} if error else {})}

    def submit(self, text, session, name, folder, runtime, model, effort, call, *, notify=None):
        project, (project_disabled, _, error) = call
        if error:
            raise ToolError(error)
        new = session is None
        takeover = False
        if new:
            if not name or not name.strip():
                raise ToolError("A new session needs a name.")
            cwd = self.folder(project, folder)
            sid, lock = uuid4().hex, nullcontext()
        else:
            row = self.session(session, project)
            sid = row["id"]
            lock = self.store.lock("session", sid)
            if not lock:
                raise ToolError("session is being managed")
        with lock, ExitStack() as owner_locks:
            if not new:
                row = self.store.one("SELECT * FROM sessions WHERE id=?", sid)
                if row is None:
                    raise ToolError(f"unknown session: {sid}")
                self.require_local_runner(sid)
                takeover = row["owner"] != self.store.owner
                if takeover:
                    owner_lock = self.store.lock("owner", row["owner"])
                    if owner_lock is None:
                        raise ToolError("This worker belongs to another active main session and is read-only.")
                    owner_locks.enter_context(owner_lock)
                if name is not None or any(value is not None and value != row[key] for key, value in (
                    ("folder", str(self.folder(project, folder)) if folder is not None else None),
                    ("runtime", runtime), ("model", model), ("effort", effort),
                )):
                    raise ToolError("A follow-up keeps the session's name, folder, runtime, model, and effort.")
                cwd, runtime = Path(row["folder"]), row["runtime"]
            folder_disabled = set()
            if cwd != project:
                folder_disabled, _, error = settings(cwd, self.runtimes)
                if error:
                    raise ToolError(error)
            if runtime is None:
                enabled = self.runtimes.keys() - (project_disabled | folder_disabled)
                runtime = next((name for name in self.runtimes if name in enabled), None)
            if runtime is None:
                raise ToolError("No runtime is enabled by the project and job folder settings.")
            if runtime not in self.runtimes:
                raise ToolError(f"unknown runtime: {runtime}")
            for path, disabled in ((project, project_disabled), (cwd, folder_disabled)):
                if runtime in disabled:
                    raise ToolError(f"{runtime} is disabled in {path / '.worker-hub.yaml'}.")
            record = (name, str(project), str(cwd), runtime, model, effort) if new else None
            session_name = name if new else row["name"]
            try:
                completion = partial(notify, session_name, sid) if notify else None
                jid, task = self.jobs.submit(sid, self.runtimes[runtime], text, record,
                                             takeover=takeover, notify=completion)
                return sid, session_name, jid, task
            except sqlite3.IntegrityError as exc:
                if takeover:
                    raise ToolError(
                        f"You already own a session named {row['name']!r}. Cannot take over this session."
                    ) from exc
                raise ToolError(f"session name {name!r} is already in use; use session to follow up.") from exc

    @staticmethod
    def folder(project, folder):
        path = (project if folder is None else project / Path(folder).expanduser()).resolve()
        if folder is None and path in {Path("/"), Path.home().resolve()}:
            raise ToolError(f"The default project is {path}. Pass folder to choose a working directory.")
        if not path.is_dir():
            raise ToolError(f"working folder is not a directory: {path}")
        return path

    async def turn_control(self, op, ref, text=None):
        row = self.session(ref)
        self.require_local_runner(row["id"])
        self.own(row)
        runtime = self.runtimes[row["runtime"]]
        if error := unsupported(runtime, op):
            raise ToolError(error)
        job = self.store.one("SELECT id FROM jobs WHERE session=? AND runner=? AND state='running'",
                             row["id"], self.store.runner)
        if not job:
            raise ToolError("no running job")
        return await self.jobs.control(job["id"], runtime, op, text)


def build_server(runtimes=None, *, home=None, project=None, owner=None):
    reason, ancestry_warning = recursion_status()
    if reason:
        return FastMCP("worker-hub", version=__version__, instructions=reason)
    home = Path(home or os.getenv("WORKER_HUB_HOME") or "~/.worker-hub").expanduser().resolve()
    owner = owner or os.getenv("WORKER_HUB_OWNER") or os.getenv("CLAUDE_CODE_HOST_SESSION_ID") or PROCESS_OWNER
    drivers = registry(runtimes)
    project_settings = ProjectSettings(project or os.getenv("WORKER_HUB_PROJECT"), drivers)

    @asynccontextmanager
    async def lifespan(server):
        store = Store(home, owner)
        with closing(store.db):
            owner_lock = await asyncio.to_thread(store.lock, "owner", owner, fcntl.LOCK_SH, True)
            with owner_lock, store.lock("runner", store.runner, fcntl.LOCK_SH, True):
                store.recover()
                server.app = Hub(store, drivers)
                try:
                    yield {}
                finally:
                    await server.app.jobs.close()
                    await asyncio.gather(*(driver.close() for driver in drivers.values()))

    mcp = FastMCP("worker-hub", version=__version__, lifespan=lifespan, middleware=[project_settings],
                  instructions=INSTRUCTIONS)
    mcp.add_extension(AssignTasks(name=f"worker-hub-{uuid4().hex}", url="memory://", concurrency=100,
                                  execution_ttl=timedelta(hours=24)))

    @mcp.tool(task=True)
    async def assign(text: str, ctx: Context, session: str | None = None, name: str | None = None,
                     folder: str | None = None, runtime: str | None = None, model: str | None = None,
                     effort: str | None = None) -> dict:
        """Submit a worker job. An MCP task returns the answer later, and a plain call returns a receipt."""
        app = mcp.app
        task_ctx = get_task_context()
        key = (task_ctx.task_scope, task_ctx.task_id) if task_ctx else None
        if key in app.cancelling:
            raise asyncio.CancelledError
        request = ctx.request_context
        thread = codex_thread(request.meta or {}) if key is None and request else None
        notify = partial(queue_codex, thread) if thread else None
        sid, session_name, jid, task = app.submit(
            text, session, name, folder, runtime, model, effort, project_settings.current(), notify=notify,
        )
        if key is None:
            message = ("You will get a Codex message when the job ends. Call result for the answer." if notify else
                       "Check list and result for progress and the final answer.")
            return {"id": jid, "session": sid, "name": session_name, "state": "queued",
                    "message": message}
        app.assign_tasks[key] = jid
        try:
            await asyncio.shield(task)
            return app.store.job(jid)
        finally:
            app.assign_tasks.pop(key, None)

    @mcp.tool
    async def steer(session: str, text: str) -> dict:
        """Add a message to the running turn."""
        return await mcp.app.turn_control("steer", session, text)

    @mcp.tool
    async def interrupt(session: str) -> dict:
        """Stop the running turn while keeping queued jobs."""
        return await mcp.app.turn_control("interrupt", session)

    @mcp.tool(name="list")
    async def list_sessions(all: bool = False, archived: bool = False) -> list[dict]:
        """List your workers and inactive owners' workers in this project.

        Use all for every owner and archived for hidden workers.
        """
        store = mcp.app.store
        store.recover()
        project, _ = project_settings.current()
        rows = store.rows("SELECT id,name,runtime,folder,project,owner,last_activity FROM sessions "
                          "WHERE archived=? AND (? OR owner=? OR project=?) ORDER BY last_activity DESC",
                          archived, all, owner, str(project))
        owners, visible = {}, []
        for row in rows:
            row_owner = row["owner"]
            if row_owner not in owners:
                owners[row_owner] = store.active(row_owner)
            if not all and row_owner != owner and owners[row_owner]:
                continue
            sid = row["id"]
            unfinished = store.unfinished(sid)
            latest = store.one("SELECT state FROM jobs WHERE session=? ORDER BY rowid DESC LIMIT 1", sid)
            state = unfinished[0]["state"] if unfinished else (
                "needs_input" if latest and latest["state"] == "needs_input" else "idle")
            row.update(state="archived" if archived else state, last_message=store.last_message(session=sid),
                       owner_active=owners[row_owner], unfinished_jobs=unfinished)
            visible.append(row)
        return visible

    @mcp.tool
    async def result(job: str | None = None, session: str | None = None) -> dict:
        """Return a job by ID, or the latest job and all job IDs in a session."""
        app = mcp.app
        app.store.recover()
        if (job is None) == (session is None):
            raise ToolError("give exactly one of job or session")
        if job is not None:
            if row := app.store.job(job):
                return row
            raise ToolError(f"unknown job: {job}")
        project, _ = project_settings.current()
        sid = app.session(session, project)["id"]
        ids = [row["id"] for row in app.store.rows("SELECT id FROM jobs WHERE session=? ORDER BY rowid", sid)]
        if ids and (row := app.store.job(ids[-1])):
            return {**row, "jobs": ids}
        raise ToolError(f"unknown session: {session}")

    @mcp.tool
    async def transcript(session: str, since: int | None = None, limit: int = 50, job: str | None = None) -> dict:
        """Read recent events or pass since=0 to page forward by event ID."""
        if limit < 1 or (since is not None and since < 0):
            raise ToolError("limit must be positive and since must be nonnegative")
        project, _ = project_settings.current()
        return mcp.app.store.transcript(mcp.app.session(session, project)["id"], since, limit, job)

    @mcp.tool
    async def archive(session: str) -> dict:
        """Hide an idle session."""
        return await mcp.app.manage(mcp.app.session(session)["id"], "archive")

    @mcp.tool
    async def unarchive(session: str) -> dict:
        """Restore an archived session."""
        return await mcp.app.manage(mcp.app.session(session)["id"], "unarchive")

    @mcp.tool
    async def delete(session: str) -> dict:
        """Permanently remove an idle session and its history."""
        return await mcp.app.manage(mcp.app.session(session)["id"], "delete")

    @mcp.tool
    async def prune(older_than: float = 24) -> dict:
        """Archive idle sessions older than the given number of hours."""
        if not 0 <= older_than < float("inf"):
            raise ToolError("older_than must be a nonnegative finite number of hours")
        app = mcp.app
        cutoff = time.time() - older_than * 3600
        archived, warnings = [], []
        for row in app.store.rows("SELECT id FROM sessions WHERE archived=0 AND last_activity<?", cutoff):
            sid = row["id"]
            try:
                if outcome := await app.manage(sid, "archive", cutoff):
                    archived.append(sid)
                    if warning := outcome.get("warning"):
                        warnings.append(f"{sid}: {warning}")
            except ToolError as exc:
                warnings.append(f"{sid}: {exc}")
        return {"archived": archived, "warnings": warnings}

    @mcp.tool
    async def catalog() -> dict:
        """List available runtimes, capabilities and model defaults for this project."""
        project, (disabled, warnings, _) = project_settings.current()
        warnings = list(warnings)
        if ancestry_warning:
            warnings.append(ancestry_warning)
        entries = {}
        for name, driver in drivers.items():
            entry = {"supports": sorted(driver.supports),
                     "unsupported": sorted(op for op in OPERATIONS if unsupported(driver, op)),
                     "disabled": name in disabled, "models": {}}
            try:
                entry["models"] = await driver.models()
            except Exception as exc:
                warnings.append(f"{name}: {exc}")
            entries[name] = entry
        return {"runtimes": entries, "default_folder": str(project), "warnings": warnings}

    return mcp


def main():
    build_server().run(transport="stdio", show_banner=False)


if __name__ == "__main__":
    main()
