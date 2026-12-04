"""Unit-level lifetime check using the exact Batcher class body from the pinned wheel."""
import ast
import asyncio
import hashlib
import json
import logging
from importlib.metadata import distribution
from pathlib import Path
from typing import AsyncGenerator, Generic, Iterable, List, Optional, TypeVar


async def check():
    wheel=distribution("ray")
    assert wheel.version=="2.60.0"
    suffix="ray/llm/_internal/serve/utils/batcher.py"
    path=Path(wheel.locate_file(suffix))
    raw=path.read_bytes()
    cls,=[n for n in ast.parse(raw).body if isinstance(n,ast.ClassDef) and n.name=="Batcher"]
    # Only the class body is loaded to keep the CPU unit independent of optional engine libraries.
    # The test supplies an explicit positive interval; the configuration default is never used.
    scope={**globals(),"T":TypeVar("T"),"MODEL_RESPONSE_BATCH_TIMEOUT_MS":1,"logger":logging.getLogger("audit")}
    exec(compile(ast.Module(body=[cls],type_ignores=[]),str(path),"exec"),scope)
    cancelled=asyncio.Event();can_finish=asyncio.Event();finished=asyncio.Event()
    async def engine_stream():
        try:
            yield "first"
            await asyncio.Event().wait()
        finally:
            cancelled.set()
            await can_finish.wait()
            finished.set()
    batch=scope["Batcher"](engine_stream(),interval_ms=1)
    stream=batch.stream()
    first=await anext(stream)
    await stream.aclose()
    await asyncio.wait_for(cancelled.wait(),3)
    pending_after_aclose=not finished.is_set() and not batch.read_task.done()
    can_finish.set()
    await asyncio.gather(batch.read_task,return_exceptions=True)
    assert pending_after_aclose and finished.is_set()
    print(json.dumps({"scope":"CPU lifetime unit; real Batcher class, deliberately delayed generator cleanup",
                      "ray":wheel.version,"module":suffix,"sha256":hashlib.sha256(raw).hexdigest(),
                      "first":first,"engine_reader_pending_after_outer_aclose":pending_after_aclose},indent=2))


if __name__=="__main__":
    asyncio.run(check())
