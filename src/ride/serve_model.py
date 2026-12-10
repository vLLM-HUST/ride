"""Manage a single scoped Ray Serve LLM application as a RIDE model Job."""
import hashlib
import json
from pathlib import Path
import re
import shlex
import signal
import sys
import threading
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import urlopen


def configuration(path, digest):
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Frozen application configuration differs")
    value = json.loads(raw)
    name = value["id"]
    if not re.fullmatch(r"ride-v01-[a-z0-9-]+", name):
        raise ValueError("Expected an isolated ride-v01-* id")
    endpoint = urlsplit(value["endpoint"])
    if endpoint.scheme not in ("http", "https") or not endpoint.hostname or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment or endpoint.path != "/" + name:
        raise ValueError("Endpoint must include exactly the isolated application route")
    if "external_scaler_enabled" in value and type(value["external_scaler_enabled"]) is not bool:
        raise ValueError("Expected a boolean external_scaler_enabled")
    if value.get("external_scaler_enabled") and value.get("autoscaling_policy"):
        raise ValueError("Application autoscaling policy conflicts with an external writer")
    if "application_provider" in value:
        if "args" in value:
            raise ValueError("Choose one application builder")
        ids = value["model_ids"]
        if not isinstance(ids, list):
            raise ValueError("Expected model_ids array")
    else:
        models = value["args"]["llm_configs"]
        if value.get("external_scaler_enabled"):
            fixed = [value["args"].get("ingress_deployment_config", {})]
            fixed.extend(m.get("deployment_config", {}) for m in models)
            if any(type(c.get("num_replicas")) is not int or c["num_replicas"] < 1
                   or c.get("autoscaling_config") is not None for c in fixed):
                raise ValueError("External writer requires fixed initial capacity for ingress and models")
        ids = [model["model_loading_config"]["model_id"] for model in models]
    if not ids or not all(isinstance(i, str) and i for i in ids) or len(set(ids)) != len(ids):
        raise ValueError("Expected distinct nonempty model identifiers")
    return value, ids


class Adapter:
    @staticmethod
    def load(spec):
        path, digest = spec["configuration"], spec["configuration_sha256"]
        if not Path(path).is_absolute():
            raise ValueError("Absolute worker-visible configuration required")
        config, ids = configuration(path, digest)
        if (spec["id"], spec["endpoint"]) != (config["id"], config["endpoint"]) or spec["model"] not in ids:
            raise ValueError("Model service binding differs")
        return config, ids

    @classmethod
    def command(cls, spec):
        cls.load(spec)
        return shlex.join(["python3", "-m", "ride.serve_model", spec["configuration"], spec["configuration_sha256"]])

    @classmethod
    def probe_runtime(cls, spec, dashboard):
        import os
        from ride.sdk import PeerClient
        config, _ = cls.load(spec)
        peer = PeerClient(dashboard, token=os.environ.get("RAY_AUTH_TOKEN"), timeout=3)
        applications = peer.get("/api/serve/applications/")["applications"]
        matches = [a for name, a in applications.items()
                   if a["route_prefix"] == "/" + config["id"] and name.startswith(config["id"] + "-")]
        if len(matches) != 1 or matches[0]["status"] != "RUNNING":
            return {"model_ready": False}
        deployments = matches[0]["deployments"]
        if not deployments or any(d["status"] != "HEALTHY" or
                not any(r["state"] == "RUNNING" for r in d["replicas"]) for d in deployments.values()):
            return {"model_ready": False}
        return cls.probe(spec)

    @classmethod
    def probe(cls, spec):
        config, ids = cls.load(spec)
        with urlopen(config["endpoint"]+"/v1/models", timeout=2) as response:
            actual = sorted(m["id"] for m in json.load(response)["data"])
        return {"model_ready":actual == sorted(ids), "identity":{"model_ids":actual, "route":config["id"]}}


def proxy_routes(endpoint, *, empty):
    try:
        with urlopen(endpoint + "/-/routes", timeout=5) as response:
            return json.load(response)
    except HTTPError as error:
        # Ray 2.60 returns this exact response until its first route is installed.
        with error:
            if error.code == 503 and empty and error.read().strip() == b"Route table is not populated yet.":
                return {}
        raise


def verify_llm_router_timeout():
    import asyncio
    from ray.llm._internal.serve.core.ingress.ingress import router_request_timeout
    async def check_timeout():
        async with router_request_timeout(-1):
            await asyncio.sleep(0.01)
    asyncio.run(check_timeout())


def main():
    import ray
    from ray import serve
    import os
    config, _ = configuration(*sys.argv[1:])
    if ray.__version__ != "2.60.0" or os.environ.get("RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT") != "-1":
        raise RuntimeError("Requires verified Ray 2.60.0 unlimited-timeout runtime")
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    ray.init(address="auto", namespace=config["id"])
    # Job-specific Serve name prevents deletion or replacement of another Job's application.
    name = config["id"] + "-" + str(ray.get_runtime_context().get_job_id())
    prefix = "/" + config["id"]
    info = serve.status()
    if not info.proxies or name in info.applications:
        raise RuntimeError("Expected an existing isolated Serve proxy and a new application")
    endpoint = config["endpoint"].rsplit("/", 1)[0]
    # Check actual proxy routes before submission. Concurrent colliding Serve routes are rejected by Ray.
    routes = proxy_routes(endpoint, empty=not info.applications)
    if prefix in routes:
        raise RuntimeError("Application route already occupied")
    try:
        if "application_provider" in config:
            from .sdk.serve import build_application
            application = build_application(config["application_provider"])
        else:
            from ray.serve.llm import build_openai_app

            verify_llm_router_timeout()
            application = build_openai_app(config["args"])
        serve.run(application, name=name, route_prefix=prefix,
                  external_scaler_enabled=config.get("external_scaler_enabled", False))
        print(json.dumps({"application":name,"route":prefix,"job":str(ray.get_runtime_context().get_job_id())}),flush=True)
        stop.wait()
    finally:
        if name in serve.status().applications:
            serve.delete(name)
        ray.shutdown()


if __name__ == "__main__":
    main()
