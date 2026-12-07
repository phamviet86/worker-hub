import asyncio
from uuid import uuid4

from fastmcp_tasks import call_tool_task


async def call(client, tool, **arguments):
    return (await client.call_tool(tool, arguments)).data


async def assign_task(client, **arguments):
    task = await call_tool_task(client, "assign", arguments)
    return (await task.result()).data


async def until(read, predicate=bool, timeout=5):
    async with asyncio.timeout(timeout):
        while not predicate(value := await read()):
            await asyncio.sleep(0.01)
        return value


class FakeRuntime:
    name = "fake"
    supports = frozenset()

    def __init__(self):
        self.vendor_sessions = set()
        self.release = asyncio.Event()
        self.on_event = None

    async def models(self):
        return {"fake": {"efforts": [], "default": True}}

    async def open(self, cwd, model, effort):
        tid = uuid4().hex
        self.vendor_sessions.add(tid)
        return tid

    async def send(self, session, text, on_event, stop):
        if text == "wait":
            self.on_event = on_event
            await self.release.wait()
        assert not stop.done()
        return f"echo: {text}", "completed"

    async def close(self):
        pass
