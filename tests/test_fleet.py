import asyncio
from pathlib import Path
import json

import pytest

from ride.fleet import Scheduler, topology, launch


def test_identity():
    for members in [["10.0.0.1"] * 2, ["0.0.0.0"], ["8.8.8.8"], []]:
        with pytest.raises(ValueError):
            topology({"members": members, "run": "test"}, 0)
    with pytest.raises(ValueError):
        topology({"members": ["127.0.0.1"], "run": "test"}, 1)


def test_slow_host_and_failed_requests():
    async def run():
        pool = Scheduler(2, 1)
        async with pool.acquire() as slow:
            for _ in range(5):
                with pytest.raises(RuntimeError):
                    async with pool.acquire() as fast:
                        assert fast != slow
                        raise RuntimeError()
            async with pool.acquire():
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(pool.acquire().__aenter__(), 0.01)
        assert pool.active == [0, 0]
        assert pool.peak == [1, 1]
        assert pool.counts == [1, 6]
    asyncio.run(run())


def test_entry_refuses_existing_state_or_excess_time(tmp_path):
    Path(tmp_path, "fleet.json").write_text(json.dumps({"deadline_seconds": 1800}))
    with pytest.raises(ValueError, match="deadline"):
        launch(tmp_path)
    Path(tmp_path, "state.json").touch()
    with pytest.raises(ValueError, match="fresh"):
        launch(tmp_path)
    assert not (tmp_path / "fleet.started").exists()


def test_one_ingress_routes_and_shuts_down():
    from aiohttp import web, ClientSession
    from ride.fleet import serve

    async def run():
        async def answer(request):
            return web.Response(body=await request.read())
        app = web.Application()
        app.router.add_post("/v1/tasks", answer)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        cfg = dict(run="test", per_node=2, port=runner.addresses[0][1], ingress=0,
                   members=["127.0.0.1"], runtime_seconds=6, join_seconds=2)
        import socket
        def free():
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]
        cfg.update(backend_port=cfg["port"], port=free(), ingress=free())
        async def client(url):
            async with ClientSession() as session:
                async with session.post(url, json={"id": 5}) as r:
                    assert r.status == 200 and await r.json() == {"id": 5}
                    assert r.headers["X-Ride-Rank"] == "0"
                    assert int(r.headers["X-Ride-Forward-Us"]) >= int(r.headers["X-Ride-Backend-Us"]) > 0
                    assert int(r.headers["X-Ride-Queue-Us"]) >= 0
                async with session.post(url, json={}, headers={"X-Ride-Index": "1"}) as r:
                    assert r.status == 400
                cfg["allow_static"] = True
                async with session.post(url, json={}, headers={"X-Ride-Index": "1"}) as r:
                    assert r.status == 200 and r.headers["X-Ride-Order"] == "2"
                async with session.post(url, data="no") as r:
                    assert r.status == 415
                async with session.get(f"http://127.0.0.1:{cfg['port']}/ready") as r:
                    assert r.status == 403
        try:
            await serve(cfg, 0, client)
        finally:
            await runner.cleanup()
    asyncio.run(run())


def test_static_does_not_block_other_peers():
    async def run():
        pool = Scheduler(2, 1)
        async with pool.acquire(1):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(pool.acquire(1).__aenter__(), 0.01)
            async with pool.acquire() as other:
                assert other == 0
        assert pool.active == [0, 0]
        assert pool.counts == [1, 1]
    asyncio.run(run())
