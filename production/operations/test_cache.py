from types import SimpleNamespace

import pytest
from ride_serve_kv import CacheControl, CacheOwner
from ride_serve_kv.prefix import PrefixCopy


def test_actor_surface_and_default_denial():
    assert {name for name in vars(CacheOwner) if not name.startswith("__")} == {"apply","observe"}
    cache=CacheControl.__new__(CacheControl)
    cache.mode="observe"
    with pytest.raises(PermissionError):
        cache.apply({},None)


def test_routable_app_cannot_reset():
    cache=CacheControl.__new__(CacheControl)
    cache.epoch=1
    cache.cfg={}
    cache.mode="reset_prefix_cache"
    observed=dict(healthy=True,deployed_at=1,route_prefix="/",target=1,replicas=[dict(state="RUNNING")])
    cache.owner=SimpleNamespace(apply=lambda r,c,o,e:e({},observed))
    with pytest.raises(ValueError,match="isolated"):
        cache.apply({},None)


def test_copy_rejects_replaced_replica():
    copy=PrefixCopy.__new__(PrefixCopy)
    copy.instances={"a":{"actor_id":"1"},"b":{"actor_id":"2"}}
    with pytest.raises(ValueError,match="replaced"):
        copy.execute("copy",dict(source="a",target="b",tokens=[1]*256),
                     {"replicas":[dict(replica_id="a",actor_id="3",state="RUNNING")]})


@pytest.mark.asyncio
async def test_reset_excludes_concurrent_generation_and_recovers_on_error():
    import asyncio
    from ride_serve_kv.quiescence import GenerationGate
    gate=GenerationGate()
    entered=asyncio.Event()
    async def observe():
        async with gate.generation():
            entered.set()
            with pytest.raises(RuntimeError):
                async with gate.reset():
                    pytest.fail("Reset overlapped a generation")
    with pytest.raises(ValueError):
        async with gate.reset():
            pending=asyncio.create_task(observe())
            await asyncio.sleep(0)
            assert not entered.is_set()
            raise ValueError("engine failure")
    await asyncio.wait_for(pending,1)
    assert entered.is_set() and gate.active==0


@pytest.mark.asyncio
async def test_stream_cancel_retains_lease_until_engine_cleanup():
    import asyncio
    from ride_serve_kv.quiescence import GenerationGate
    gate = GenerationGate()
    closing, release = asyncio.Event(), asyncio.Event()

    async def engine():
        try:
            yield "token"
        finally:
            closing.set()
            await release.wait()

    async def open_stream():
        return engine()

    stream = gate.track(open_stream, True)
    assert await anext(stream) == ["token"]
    close = asyncio.create_task(stream.aclose())
    await closing.wait()
    close.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close
    with pytest.raises(RuntimeError):
        async with gate.reset():
            pytest.fail("reset during pending engine cleanup")
    release.set()
    for _ in range(3):
        await asyncio.sleep(0)
    assert gate.active == 0
    with pytest.raises(RuntimeError, match="replace this replica"):
        async with gate.reset():
            pytest.fail("an interrupted engine stream lacked a confirmed abort")
