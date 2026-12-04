"""Replica-local exclusion on one asyncio event loop, spanning the entire generation stream."""
import asyncio
from contextlib import asynccontextmanager


class GenerationGate:
    def __init__(self):
        self.open = asyncio.Event()
        self.open.set()
        self.active = 0
        self.uncertain_engine_state = False

    @asynccontextmanager
    async def generation(self):
        while not self.open.is_set():
            await self.open.wait()
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1

    async def track(self, open_stream, pack):
        # The native Batcher detaches its reader. Own the engine generator directly.
        async with self.generation():
            try:
                stream = await open_stream()
            except BaseException:
                self.uncertain_engine_state = True
                raise
            exhausted = False
            try:
                async for item in stream:
                    yield [item] if pack else item
                exhausted = True
            finally:
                if not exhausted:
                    # Ray does not acknowledge the nested vLLM abort. Only a new
                    # replica can clear this fence. Ordinary generation continues.
                    self.uncertain_engine_state = True
                cleanup = asyncio.ensure_future(stream.aclose())
                # Retain a separate lease even if the outer task is cancelled again.
                self.active += 1
                def finished(task):
                    if not task.cancelled() and task.exception() is None:
                        self.active -= 1
                    # Failed cleanup leaves the target unavailable for destructive reset.
                cleanup.add_done_callback(finished)
                await asyncio.shield(cleanup)

    @asynccontextmanager
    async def reset(self):
        if self.uncertain_engine_state:
            raise RuntimeError("Unconfirmed engine shutdown; replace this replica before KV maintenance")
        if self.active or not self.open.is_set():
            raise RuntimeError("KV target has active generations or maintenance")
        self.open.clear()
        try:
            yield
        finally:
            self.open.set()
