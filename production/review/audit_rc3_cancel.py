"""Exercise two cancellation positions with the installed candidate gate and a CPU stream."""
import asyncio
import hashlib
import json
from pathlib import Path

from ride_serve_kv import quiescence


async def probe(cancel_pending_read):
    gate = quiescence.GenerationGate()
    reading, closing, release, done = (asyncio.Event() for _ in range(4))

    async def stream():
        try:
            yield "token"
            reading.set()
            await asyncio.Event().wait()
        finally:
            closing.set()
            await release.wait()
            done.set()

    async def open_stream():
        return stream()

    wrapped = gate.track(open_stream, True)
    assert await anext(wrapped) == ["token"]
    if cancel_pending_read:
        task = asyncio.create_task(anext(wrapped))
        await reading.wait()
        task.cancel()
    else:
        task = asyncio.create_task(wrapped.aclose())
    await closing.wait()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    try:
        async with gate.reset():
            admitted = True
    except RuntimeError:
        admitted = False
    active = gate.active
    release.set()
    for _ in range(4):
        await asyncio.sleep(0)
    return dict(reset_allowed_during_unfinished_cleanup=admitted, active_before_release=active,
                engine_cleanup_completed=done.is_set(), active_after_release=gate.active)


async def main():
    print(json.dumps(dict(
        scope="CPU stream fixture; installed candidate gate",
        module_sha256=hashlib.sha256(Path(quiescence.__file__).read_bytes()).hexdigest(),
        close_then_cancel=await probe(False), pending_read_cancel_twice=await probe(True)), indent=2))


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), 5))
