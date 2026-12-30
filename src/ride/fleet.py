"""One HTTP ingress for a fixed allocation of private single-host services.

Only the coordinator accepts client requests (on loopback). Each peer accepts
only the coordinator's IP in the trusted job network. Never bind a Ray API.
"""
import asyncio
import json
import os
import ipaddress
import sys
import subprocess
import time
from contextlib import asynccontextmanager
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Scheduler:
    def __init__(self, size, limit):
        require(1 <= size <= 128 and 1 <= limit <= 256, "invalid fleet size or concurrency")
        self.limit = limit
        self.active = [0] * size
        self.counts = [0] * size
        self.peak = [0] * size
        self.next = 0
        self.available = asyncio.Condition()

    @asynccontextmanager
    async def acquire(self, preferred=None):
        n = len(self.active)
        require(preferred is None or 0 <= preferred < n, "invalid target")
        async with self.available:
            if preferred is None:
                await self.available.wait_for(lambda: min(self.active) < self.limit)
                rank = min(range(n), key=lambda i: (self.active[i], (i - self.next) % n))
                self.next = (rank + 1) % n
            else:
                rank = preferred
                await self.available.wait_for(lambda: self.active[rank] < self.limit)
            self.active[rank] += 1
            self.peak[rank] = max(self.active[rank], self.peak[rank])
            self.counts[rank] += 1
        try:
            yield rank
        finally:
            async with self.available:
                self.active[rank] -= 1
                self.available.notify_all()


def topology(data, rank):
    peers = data["members"]
    require(0 <= rank < len(peers) <= 128, "invalid rank")
    require(len(set(peers)) == len(peers), "duplicate peer address")
    for value in peers:
        ip = ipaddress.IPv4Address(value)
        require(ip.is_private and not ip.is_unspecified and not ip.is_multicast,
                "fleet requires private IPv4 addresses")
    require(data["run"] and isinstance(data["run"], str), "missing run identity")
    return peers


async def serve(config, rank, exercise):
    import aiohttp
    from aiohttp import web

    peers = topology(config, rank)
    leader, me = peers[0], peers[rank]
    scheduler = Scheduler(len(peers), config["per_node"])
    backend = "http://127.0.0.1:%d/v1/tasks" % config["backend_port"]
    port = config["port"]
    ingress = config["ingress"]
    address = f"http://127.0.0.1:{ingress}/v1/tasks"
    run = config["run"]
    finish = asyncio.Event()
    state = {"ok": False}
    ready = config.get("join_seconds", 480)
    timeout = aiohttp.ClientTimeout(total=config.get("request_seconds", 180))
    max_response = 16 << 20

    async def forward(client, url, request, headers, target):
        if request.content_type != "application/json":
            raise web.HTTPUnsupportedMediaType()
        body = await request.read()
        start = time.monotonic_ns()
        try:
            async with client.post(url, data=body, headers=headers, allow_redirects=False) as r:
                data = bytearray()
                async for block in r.content.iter_chunked(65536):
                    if len(data) + len(block) > max_response:
                        raise web.HTTPBadGateway()
                    data.extend(block)
                if 300 <= r.status < 400:
                    raise web.HTTPBadGateway()
                elapsed = str((time.monotonic_ns() - start) // 1000)
                timing = {"X-Ride-Rank": str(target), "X-Ride-Backend-Us": elapsed}
                if client is remote:
                    timing["X-Ride-Forward-Us"] = elapsed
                    timing["X-Ride-Backend-Us"] = r.headers.get("X-Ride-Backend-Us", "missing")
                return web.Response(body=bytes(data), status=r.status, content_type="application/json",
                                    headers=timing)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            raise web.HTTPBadGateway() from None

    headers = {"Content-Type": "application/json", "X-Ride-Run": run}
    base = [f"http://{ip}:{port}" for ip in peers]
    local = aiohttp.TCPConnector(limit=config["per_node"])
    outbound = aiohttp.TCPConnector(local_addr=(leader, 0), limit=len(peers)*config["per_node"]) if not rank else None
    async with aiohttp.ClientSession(connector=local, timeout=timeout) as engine, \
            aiohttp.ClientSession(connector=outbound, timeout=timeout) as remote:
        async def peer(request):
            if request.remote != leader or request.headers.get("X-Ride-Run") != run:
                raise web.HTTPForbidden()
            if request.path == "/ready":
                return web.json_response({"rank": rank, "run": run})
            if request.path == "/finish":
                state["ok"] = (await request.json()) == {"success": True}
                finish.set()
                return web.json_response({"rank": rank})
            return await forward(engine, backend, request, {"Content-Type": "application/json"}, rank)

        async def dispatch(request):
            if request.content_type != "application/json":
                raise web.HTTPUnsupportedMediaType()
            preferred = None
            if "X-Ride-Index" in request.headers:
                index = request.headers["X-Ride-Index"]
                if not (config.get("allow_static") and index.isascii() and
                        index.isdecimal() and len(index) <= 12):
                    raise web.HTTPBadRequest()
                preferred = int(index) % len(peers)
            start = time.monotonic_ns()
            async with scheduler.acquire(preferred) as i:
                wait = (time.monotonic_ns() - start) // 1000
                active = scheduler.active[i]
                order = sum(scheduler.counts)
                response = await forward(remote, base[i]+"/task", request, headers, i)
                response.headers.update({"X-Ride-Queue-Us": str(wait),
                                         "X-Ride-Active": str(active), "X-Ride-Order": str(order)})
                return response

        async def join(i):
            end = time.monotonic() + ready
            while time.monotonic() < end:
                try:
                    async with remote.get(base[i]+"/ready", headers=headers, timeout=3,
                                          allow_redirects=False) as r:
                        require(r.status == 200 and await r.json() == {"rank": i, "run": run},
                                "peer identity mismatch")
                        return
                except (aiohttp.ClientConnectionError, asyncio.TimeoutError):
                    await asyncio.sleep(0.5)
            raise TimeoutError(f"missing rank {i}")

        async def close(i, success):
            async with remote.post(base[i]+"/finish", headers=headers, json={"success": success},
                                   timeout=5, allow_redirects=False) as response:
                require(response.status == 200 and (await response.json())["rank"] == i,
                        "peer did not acknowledge shutdown")

        @asynccontextmanager
        async def listen(host, number, routes):
            app = web.Application(client_max_size=1024*1024)
            app.add_routes(routes)
            runner = web.AppRunner(app, access_log=None, shutdown_timeout=6)
            await runner.setup()
            try:
                await web.TCPSite(runner, host, number, backlog=1024).start()
                yield
            finally:
                await runner.cleanup()

        routes = [web.get("/ready", peer), web.post("/task", peer), web.post("/finish", peer)]
        async with listen(me, port, routes):
            if rank:
                await asyncio.wait_for(finish.wait(), ready+config["runtime_seconds"]+15)
                require(state["ok"], "leader aborted")
            else:
                ok = False
                try:
                    await asyncio.gather(*(join(i) for i in range(len(peers))))
                    async with listen("127.0.0.1", ingress, [web.post("/v1/tasks", dispatch)]):
                        print("RIDE_FLEET_READY", run, len(peers), address, flush=True)
                        await asyncio.wait_for(exercise(address), config["runtime_seconds"])
                        require(not any(scheduler.active), "undrained requests")
                        require(all(scheduler.counts), "idle peer")
                        ok = True
                finally:
                    results = await asyncio.gather(*(close(i, ok) for i in range(1, len(peers))),
                                                   return_exceptions=True)
                    if ok:
                        require(all(x is None for x in results), "incomplete shutdown")
                print("RIDE_FLEET_COUNTS", run, scheduler.counts, scheduler.peak, flush=True)


def launch(directory):
    """Run the trusted site bundle under an exclusive lock; own only its children."""
    import fcntl
    import signal

    root = Path(directory).resolve(strict=True)
    os.umask(0o077)
    with (root / "fleet.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not any((root / f).exists() for f in ("state.json", "fleet.started", "packages")),
                "fleet requires a fresh directory")
        cfg = json.loads((root / "fleet.json").read_text())
        limit = cfg["deadline_seconds"]
        require(isinstance(limit, int) and 5 <= limit <= 1440, "invalid deadline")
        from importlib.resources import files
        code = files("ride").joinpath("fleet.py").read_bytes()
        with (root / "ride_fleet.py").open("xb") as f:
            f.write(code)
        (root / "fleet.started").write_text(str(time.time()))
        end = time.monotonic() + limit
        def terminate(*_):
            raise SystemExit(143)
        signal.signal(signal.SIGTERM, terminate)
        for argv in ([sys.executable, "-u", "bootstrap.py"],
                     [sys.executable, "-I", "-u", "scripts/offline_serve.py", "offline-fleet", "."]):
            proc = subprocess.Popen(argv, cwd=root, start_new_session=True, stdin=subprocess.DEVNULL)
            try:
                status = proc.wait(timeout=max(0, end-time.monotonic()))
                require(status == 0, f"{argv[-1]} failed ({status})")
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait()
        require(json.loads((root / "state.json").read_text())["phase"] == "benchmark_complete",
                "offline driver did not complete")
        require(json.loads((root / "fleet.result").read_text())["ok"] is True, "missing fleet result")
        print("RIDE_FLEET_COMPLETE", os.environ.get("JOB_COMPLETION_INDEX", "local"), flush=True)


if __name__ == "__main__":
    from fleet_client import exercise

    settings = json.loads(Path("fleet.json").read_text())
    settings.update(members=json.loads(Path("members.json").read_text()))
    index = int(os.environ["JOB_COMPLETION_INDEX"])
    asyncio.run(serve(settings, index, exercise))
    Path("fleet.result").write_text(json.dumps({"rank": index, "run": settings["run"], "ok": True}))
