"""Replica-local exclusion on one asyncio event loop, spanning the entire generation stream."""
import asyncio
from contextlib import asynccontextmanager


class GenerationGate:
    def __init__(self):
        self.open = asyncio.Event()
        self.open.set()
        self.active = 0

    @asynccontextmanager
    async def generation(self):
        while not self.open.is_set():
            await self.open.wait()
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1

    @asynccontextmanager
    async def reset(self):
        if self.active or not self.open.is_set():
            raise RuntimeError("KV target has active generations or maintenance")
        self.open.clear()
        try:
            yield
        finally:
            self.open.set()
