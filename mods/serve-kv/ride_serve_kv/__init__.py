"""Exclusive single-replica cache invalidation using the installed Serve engine."""
from contextlib import nullcontext
import hashlib
from importlib import import_module
import os
import shlex
import time

from ride.sdk import PeerClient, load_configuration
from ride.sdk.external_actions import ExternalActionOwner
from pathlib import Path

NAMESPACE = "ride-kv-mods"


def name(config):
    return "kv-" + hashlib.sha256((config["application"]+"\0"+config["deployment"]).encode()).hexdigest()


def configuration(spec):
    cfg=load_configuration(spec["configuration"],spec["configuration_sha256"],role="serve-kv")
    if (spec["id"]!=cfg["id"] or spec.get("executor")!="ray" or spec["endpoint"]!=cfg["endpoint"]
            or not all(cfg.get(k) for k in ("application","deployment","writer","token_file"))):
        raise ValueError("Scoped Ray KV binding required")
    return cfg


class Adapter:
    @staticmethod
    def command(spec):
        configuration(spec)
        return shlex.join(["python3","-m","ride_serve_kv",spec["configuration"],spec["configuration_sha256"]])

    @staticmethod
    def probe(spec):
        import ray
        cfg=configuration(spec)
        actor=ray.get_actor(name(cfg),namespace=NAMESPACE)
        state=ray.get(actor.observe.remote(),timeout=5)
        return {"controller_ready":state["owner_uid"]==cfg["_sha256"],"status":state}


class CacheOwner:
    """Public Ray RPC surface. The actuator lives in a separate, non-Actor object."""
    def __init__(self, cfg):
        self.control = CacheControl(cfg)

    def observe(self):
        return self.control.observe()

    def apply(self, request, credential):
        return self.control.apply(request, credential)


class CacheControl:
    def __init__(self, cfg):
        self.cfg = cfg
        self.mode = cfg.get("kv_action", "observe")
        if self.mode not in ("observe", "reset_prefix_cache", "copy_prefix", "warm_prefix"):
            raise ValueError("Unsupported KV action")
        self.dashboard = PeerClient(cfg["endpoint"], token=os.environ.get("RAY_AUTH_TOKEN"), timeout=5)
        self.maintenance = nullcontext
        if cfg.get("maintenance_context"):
            module, separator, name = cfg["maintenance_context"].partition(":")
            if not separator or not module or not name:
                raise ValueError("Expected a configured maintenance context factory")
            self.maintenance = getattr(import_module(module), name)
        self.epoch = self.read_target()["deployed_at"]
        self.owner = ExternalActionOwner(cfg, "KVState", self.mode)
        if self.mode == "copy_prefix":
            from .prefix import PrefixCopy
            self.prefix = PrefixCopy(cfg)

    def read_target(self):
        row = self.dashboard.get("/api/serve/applications/")["applications"][self.cfg["application"]]
        dep = row["deployments"][self.cfg["deployment"]]
        return dict(application=self.cfg["application"], deployment=self.cfg["deployment"],
                    deployed_at=row["last_deployed_time_s"], route_prefix=row["route_prefix"],
                    healthy=row["status"]=="RUNNING" and dep["status"]=="HEALTHY",
                    target=dep["target_num_replicas"], replicas=[
                        {k:r.get(k) for k in ("replica_id","actor_id","state")} for r in dep["replicas"]])

    def observe(self):
        obs = self.read_target()
        obs["enabled_action"] = self.mode
        return self.owner.snapshot(obs)

    def apply(self, request, credential):
        if self.mode == "observe":
            raise PermissionError("KV mutations are disabled for this binding")

        def execute(parameters, before):
            if not before["healthy"] or before["deployed_at"] != self.epoch:
                raise ValueError("KV target changed or is unhealthy")
            started = time.monotonic()
            if self.mode == "copy_prefix":
                reply = self.prefix.execute(request["operation_id"], parameters, before)
            else:
                if (before["target"] != 1
                        or len(before["replicas"]) != 1 or before["replicas"][0]["state"] != "RUNNING"
                        or not all(before["replicas"][0][key] for key in ("replica_id", "actor_id"))):
                    raise ValueError("Replica-local KV maintenance requires one stable Ready replica")
                guarded = self.cfg.get("guarded_model") is True
                if before["route_prefix"] is not None and not guarded:
                    raise ValueError("Routable cache target requires isolated generation exclusion")
                from ray import serve
                handle = serve.get_deployment_handle(self.cfg["deployment"], app_name=self.cfg["application"])
                replica = before["replicas"][0]["replica_id"]
                if self.mode == "warm_prefix":
                    if not guarded or set(parameters) != {"tokens"}:
                        raise ValueError("Warmup requires a guarded replica and explicit token IDs")
                    identity = "ride-kv-warm-" + hashlib.sha256(request["operation_id"].encode()).hexdigest()
                    ack = handle.warm_idle_prefix.remote(credential, replica, parameters["tokens"], identity).result()
                    if ack["replica"] != replica or ack["request_id"] != identity or ack["active_generations"]:
                        raise RuntimeError("Guarded engine warmup response did not match the target")
                    reply = dict(status="ENGINE_WARMUP_RETURNED", **ack)
                elif parameters:
                    raise ValueError("Cache invalidation does not accept parameters")
                elif guarded:
                    ack = handle.reset_idle_prefix_cache.remote(credential,replica).result()
                    if ack != {"replica":replica,"active_generations":0}:
                        raise RuntimeError("Guarded engine response did not match the target")
                else:
                    handle.reset_prefix_cache.remote().result()
                if self.mode == "reset_prefix_cache":
                    reply = dict(status="ENGINE_RETURNED",replica=replica,guarded=guarded)
            after = self.read_target()
            if after != before:
                raise RuntimeError("Target changed while executing; reconcile the external effect")
            return dict(reply, elapsed_s=time.monotonic()-started)

        def effect(parameters, before):
            with self.maintenance(self.cfg, request, before) if self.cfg.get("maintenance_context") else nullcontext():
                if self.read_target() != before:
                    raise RuntimeError("KV target changed before executing the external effect")
                return execute(parameters, before)

        return self.owner.apply(request, credential, self.read_target, effect)
