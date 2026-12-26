"""One RIDE model Job owns one Serve application and its model replicas.

Ray, Starlette and aiohttp are worker-only dependencies. Engines listen on
private Unix sockets. Serve handles select replicas and propagate cancellation.
"""
import asyncio
import hashlib
from importlib import metadata, util
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
from urllib.parse import urlsplit
from urllib.request import urlopen


def _positive(value):
    return type(value) is int and value > 0


def _check_model(model):
    if not isinstance(model, dict) or model.keys() - {
        "id", "model", "args", "num_replicas", "autoscaling_config",
        "max_ongoing_requests", "ray_actor_options", "router", "mod",
    }:
        raise ValueError("Unexpected Serve model option")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}", model["id"]):
        raise ValueError("Expected a simple model alias")
    if not Path(model["model"]).is_absolute():
        raise ValueError("Expected an absolute local model path")
    if model.get("router", "p2c") not in ("p2c", "round-robin"):
        raise ValueError("Unknown Serve replica router")
    actor = model["ray_actor_options"]
    resources = actor.get("resources", {})
    if actor.keys() - {"num_cpus", "num_gpus", "resources"} or any(
        type(v) not in (float, int) or not math.isfinite(v) or v < 0
        for v in [actor.get("num_cpus", 1), *resources.values()]
    ):
        raise ValueError("Invalid Ray actor resources")
    gpu, npu = actor.get("num_gpus", 0), resources.get("NPU", 0)
    if any(type(n) is not int or n < 0 for n in (gpu, npu)) or bool(gpu) == bool(npu):
        raise ValueError("Reserve whole GPUs or NPUs for each engine replica")
    is_mod = "mod" in model
    if is_mod:
        from .serve_mod import validate_model
        if npu != 1 or "args" in model or not isinstance(model["mod"], dict):
            raise ValueError("MOD replicas require one NPU and no vLLM arguments")
        validate_model(model)
    args = model.get("args", [])
    if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
        raise ValueError("Expected an argument list")
    # Keep listener, model identity, executor and device ownership under Serve.
    it = iter(args)
    for flag in it:
        if flag in ("--enforce-eager", "--enable-prefix-caching"):
            continue
        if flag not in ("--dtype", "--max-model-len", "--gpu-memory-utilization",
                        "--max-num-seqs", "--max-num-batched-tokens", "--quantization",
                        "--kv-cache-dtype", "--seed", "--block-size"):
            raise ValueError(f"Unsupported engine option {flag}")
        value = next(it, "")
        if not value or value.startswith("-"):
            raise ValueError(f"Missing value for {flag}")
    limit = model.get("max_ongoing_requests", 1 if is_mod else 8)
    if not _positive(limit) or (is_mod and limit != 1):
        raise ValueError("Invalid max_ongoing_requests")
    if "autoscaling_config" not in model:
        if not _positive(model.get("num_replicas")):
            raise ValueError("Set positive num_replicas or autoscaling_config")
        return
    auto = model["autoscaling_config"]
    delays = {"upscale_delay_s", "downscale_delay_s"}
    if ("num_replicas" in model or not isinstance(auto, dict)
            or auto.keys() - delays - {"min_replicas", "max_replicas", "target_ongoing_requests"}
            or not all(_positive(auto.get(k)) for k in (
                "min_replicas", "max_replicas", "target_ongoing_requests"))
            or auto["min_replicas"] > auto["max_replicas"]
            or (auto["target_ongoing_requests"] != 1 if is_mod
                else auto["target_ongoing_requests"] >= limit)
            or any(type(auto[k]) not in (float, int) or not math.isfinite(auto[k])
                   or auto[k] < 0 for k in delays & auto.keys())):
        raise ValueError("Expected a single bounded Serve autoscaling policy")


def validate(spec):
    origin = urlsplit(spec["endpoint"])
    if (origin.scheme != "http" or not origin.hostname or not origin.port or
            origin.username is not None or origin.path or origin.query or origin.fragment):
        raise ValueError("Expected an explicit Serve HTTP origin with port")
    if spec.get("num_gpus") or spec.get("resources", {}).get("NPU"):
        raise ValueError("Reserve accelerators on engine replicas only")
    config = spec["serve"]
    if (set(config) - {"start_proxy", "models", "vllm_commit"}
            or type(config.get("start_proxy")) is not bool
            or not isinstance(config.get("models"), list) or not config["models"]):
        raise ValueError("Expected explicit proxy mode and models")
    for model in config["models"]:
        _check_model(model)
    if "vllm_commit" in config or any("mod" not in model for model in config["models"]):
        commit = config.get("vllm_commit")
        if not isinstance(commit, str) or not re.fullmatch("[a-f0-9]{40}", commit):
            raise ValueError("Expected a frozen HUST commit")
    ids = [model["id"] for model in config["models"]]
    if len(ids) != len(set(ids)) or spec["model"] != ids[0]:
        raise ValueError("Expected distinct aliases and matching primary model")
    return ids


def _applications(dashboard):
    from .sdk import PeerClient
    from ray._private.authentication.http_token_authentication import get_auth_headers_if_auth_enabled
    headers = get_auth_headers_if_auth_enabled({})
    token = headers.get("authorization", "").removeprefix("Bearer ")
    peer = PeerClient(dashboard, token=token, timeout=3)
    return peer.get("/api/serve/applications/")["applications"]


def _identity(spec, job):
    encoded = json.dumps(spec["serve"], sort_keys=True, allow_nan=False).encode()
    return {"job_id": job, "configuration_sha256": hashlib.sha256(encoded).hexdigest()}


class Adapter:
    @staticmethod
    def command(spec):
        validate(spec)
        payload = {k: spec[k] for k in ("endpoint", "model", "serve")}
        return shlex.join(["exec", "python3", "-m", "ride.serve_model", json.dumps(payload, allow_nan=False)])

    @staticmethod
    def deleted(dashboard, job_id):
        return job_id not in _applications(dashboard)

    @staticmethod
    def probe_runtime(spec, dashboard, job_id):
        ids = validate(spec)
        app = _applications(dashboard).get(job_id, {})
        deployments = app.get("deployments", {})
        expected = {"ingress": 1}
        for model in spec["serve"]["models"]:
            expected["engine-" + model["id"]] = model.get("num_replicas") or model["autoscaling_config"]["min_replicas"]
        if (app.get("status") != "RUNNING" or app.get("route_prefix") != "/"
                or deployments.keys() != expected.keys()):
            return {"model_ready": False}
        for name, deployment in deployments.items():
            if (deployment["status"] != "HEALTHY"
                    or sum(r["state"] == "RUNNING" for r in deployment["replicas"]) < expected[name]):
                return {"model_ready": False}
        with urlopen(spec["endpoint"] + "/v1/models", timeout=3) as response:
            catalog = json.load(response)
        identity = _identity(spec, job_id)
        ready = (catalog.get("ride") == identity
                 and sorted(row["id"] for row in catalog["data"]) == sorted(ids))
        return {"model_ready": ready, "identity": identity}


def _verify_engine(commit):
    """Require a noneditable VCS install or a clean checkout of the pinned tree."""
    package = Path(util.find_spec("vllm").origin).resolve()
    installed = []
    for name in ("vllm-hust", "vllm"):
        try:
            dist = metadata.distribution(name)
        except metadata.PackageNotFoundError:
            continue
        installed.append(dist)
    if len(installed) > 1:
        raise RuntimeError("Conflicting vLLM and vLLM-HUST distributions")
    for dist in installed:
        source = json.loads(dist.read_text("direct_url.json") or "{}")
        if (Path(dist.locate_file("vllm/__init__.py")).resolve() == package
                and source.get("vcs_info", {}).get("commit_id") == commit):
            return
    root = package.parents[1]
    if (root / ".git").exists():
        def git(*args):
            return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()
        if git("rev-parse", "HEAD") == commit and not git("status", "--porcelain", "--", "vllm"):
            return
    raise RuntimeError("Cannot verify the installed vLLM-HUST source revision")


def _engine_command(model, socket, allocated):
    actor = model["ray_actor_options"]
    count = actor.get("num_gpus") or actor["resources"]["NPU"]
    visibility = "CUDA_VISIBLE_DEVICES" if actor.get("num_gpus") else "ASCEND_RT_VISIBLE_DEVICES"
    devices = os.environ.get(visibility, "").split(",")
    if (len(set(devices)) != count or len(devices) != count or not all(devices)
            or devices != allocated.get("GPU" if actor.get("num_gpus") else "NPU")):
        raise RuntimeError("Visible device allocation differs from replica resources")
    return [sys.executable, "-m", "vllm.entrypoints.cli.main", "serve", model["model"],
            "--served-model-name", model["id"], "--uds", socket,
            "--tensor-parallel-size", str(count), "--distributed-executor-backend", "mp",
            *model.get("args", [])]


class Engine:
    async def __init__(self, model, commit):
        import ray
        _verify_engine(commit)
        allocated = ray.get_runtime_context().get_accelerator_ids()
        self.directory = tempfile.TemporaryDirectory(prefix="ride-", dir="/tmp")
        self.socket = str(Path(self.directory.name) / "engine.sock")
        self.proc = subprocess.Popen([sys.executable, "-m", "ride.serve_model",
                                      "--engine", str(os.getpid()),
                                      *_engine_command(model, self.socket, allocated)])
        try:
            await asyncio.wait_for(self._ready(model["id"]), timeout=600)
        except BaseException:
            self._stop()
            raise

    def _session(self):
        import aiohttp
        return aiohttp.ClientSession(
            connector=aiohttp.UnixConnector(path=self.socket), timeout=aiohttp.ClientTimeout(total=None))

    async def _ready(self, alias):
        import aiohttp
        async with self._session() as session:
            while self.proc.poll() is None:
                try:
                    async with session.get("http://localhost/v1/models", timeout=5) as reply:
                        if reply.status == 200:
                            catalog = await reply.json()
                            if [row["id"] for row in catalog["data"]] != [alias]:
                                raise RuntimeError("Engine catalog mismatch")
                            return
                except (aiohttp.ClientConnectionError, asyncio.TimeoutError):
                    pass
                await asyncio.sleep(1)
        raise RuntimeError(f"vLLM-HUST exited with {self.proc.returncode}")

    async def check_health(self):
        if self.proc.poll() is not None:
            raise RuntimeError("Engine exited")
        async with self._session() as session:
            async with session.get("http://localhost/health", timeout=5) as reply:
                reply.raise_for_status()

    async def __call__(self, path, body):
        async with self._session() as session:
            async with session.post("http://localhost" + path, data=body,
                                    headers={"Content-Type": "application/json"},
                                    allow_redirects=False) as reply:
                yield reply.status, reply.headers.get("Content-Type", "application/json")
                async for chunk in reply.content.iter_any():
                    yield chunk

    def _stop(self):
        if getattr(self, "proc", None) and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=25)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if hasattr(self, "directory"):
            self.directory.cleanup()

    def __del__(self):
        self._stop()


class Ingress:
    def __init__(self, identity, handles, task_models=()):
        self.identity = identity
        self.handles = handles
        self.task_models = frozenset(task_models)

    async def __call__(self, request):
        from starlette.responses import JSONResponse, StreamingResponse
        path = request.url.path
        if request.method == "GET" and path == "/v1/models":
            return JSONResponse({"object": "list", "ride": self.identity, "data": [
                {"id": key, "object": "model", "owned_by": "ride", "created": 0}
                for key in self.handles]})
        if request.method == "GET" and path == "/health":
            return JSONResponse(self.identity)
        if request.method != "POST" or path not in ("/v1/chat/completions", "/v1/completions", "/v1/tasks"):
            return JSONResponse({"error": "Unsupported route"}, status_code=404)
        body = await request.body()
        try:
            payload = json.loads(body)
            alias = payload["model"]
            handle = self.handles[alias]
        except (ValueError, KeyError, TypeError):
            return JSONResponse({"error": "Expected a configured model"}, status_code=400)
        if (path == "/v1/tasks") != (alias in self.task_models):
            return JSONResponse({"error": "Model does not support this route"}, status_code=400)
        if path == "/v1/tasks":
            from .serve_mod import validate_task
            try:
                validate_task(payload)
            except ValueError:
                return JSONResponse({"error": "Invalid task or prompt"}, status_code=400)
        result = handle.options(stream=True).remote(path, body)
        try:
            status, content_type = await anext(result)
        except BaseException:
            result.cancel()
            raise

        async def stream():
            try:
                async for chunk in result:
                    yield chunk
            finally:
                result.cancel()
        return StreamingResponse(stream(), status_code=status, headers={"Content-Type": content_type})


def build_application(serve, spec, job):
    config = spec["serve"]
    handles = {}
    task_models = []
    for model in config["models"]:
        options = {k: v for k, v in model.items() if k not in ("model", "id", "args", "router", "mod")}
        if model.get("router") == "round-robin":
            from ray.serve.experimental.round_robin_router import RoundRobinRouter
            options["request_router_config"] = {"request_router_class": RoundRobinRouter}
        if "mod" in model:
            from .serve_mod import ModReplica
            task_models.append(model["id"])
            options.setdefault("max_ongoing_requests", 1)
            replica, args = ModReplica, (model,)
        else:
            options.setdefault("max_ongoing_requests", 8)
            replica, args = Engine, (model, config["vllm_commit"])
        engine = serve.deployment(name="engine-" + model["id"], graceful_shutdown_timeout_s=60,
                                  **options)(replica)
        handles[model["id"]] = engine.bind(*args)
    return serve.deployment(name="ingress", num_replicas=1, max_ongoing_requests=256)(
        Ingress).bind(_identity(spec, job), handles, task_models)


def main():
    import ray
    from ray import serve
    spec = json.loads(sys.argv[1])
    validate(spec)
    job = os.environ["RIDE_SERVE_SUBMISSION_ID"]
    if not job or ray.__version__ != "2.60.0":
        raise RuntimeError("Expected a RIDE Job and Ray 2.60.0")
    ray.init(address="auto", namespace=job)
    # ray.init installs its own SIGTERM handler. Replace it after initialization.
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    status = serve.status()
    if status.applications:
        raise RuntimeError("Dedicated Serve root is occupied")
    if not status.proxies:
        if not spec["serve"]["start_proxy"]:
            raise RuntimeError("Missing existing Serve proxy")
        origin = urlsplit(spec["endpoint"])
        serve.start(proxy_location="HeadOnly", http_options={
            "host": origin.hostname, "port": origin.port, "request_timeout_s": None})
    application = build_application(serve, spec, job)
    if stop.is_set():
        return
    try:
        # Remain stoppable even while a large model is still loading. The
        # management probe gates readiness on the exact live deployment set.
        serve.run_many([serve.RunTarget(target=application, name=job, route_prefix="/")],
                       wait_for_ingress_deployment_creation=False,
                       wait_for_applications_running=False)
        print(json.dumps(_identity(spec, job)), flush=True)
        while not stop.wait(5):
            app = serve.status().applications.get(job)
            if app is None or app.status == "DEPLOY_FAILED":
                raise RuntimeError("Owned Serve application failed or disappeared")
    finally:
        if job in serve.status().applications:
            serve.delete(job)
        ray.shutdown()


def _exec_engine(parent, args):
    # On Linux a killed replica cannot run __del__. Arm parent-death signalling
    # in a fresh interpreter, avoiding unsafe preexec_fn in threaded Ray workers.
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGTERM, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
        raise OSError(ctypes.get_errno(), "Cannot bind engine lifetime to replica")
    if os.getppid() != parent:
        raise RuntimeError("Serve replica disappeared before engine launch")
    os.execv(args[0], args)


if __name__ == "__main__":
    if sys.argv[1] == "--engine":
        _exec_engine(int(sys.argv[2]), sys.argv[3:])
    else:
        # Serialize replica classes by their installed module name, not __main__.
        from ride.serve_model import main
        main()
