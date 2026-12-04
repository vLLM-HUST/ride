"""Exclusive single-replica cache invalidation using the installed Serve engine."""
import hashlib
import os
import shlex
import time

from ride.sdk import load_configuration
from ride.sdk.external_actions import ExternalActionOwner
from ride.sdk.serve_capacity import ServeCapacity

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
    def __init__(self,cfg):
        self.cfg=cfg
        self.adapter=ServeCapacity(cfg["endpoint"],cfg["application"],cfg["deployment"],token=os.environ.get("RAY_AUTH_TOKEN"))
        self.owner=ExternalActionOwner(cfg,"KVState","reset_prefix_cache")

    def observe(self):
        return self.owner.snapshot(self.adapter.observe())

    def apply(self,request,credential):
        return self.owner.apply(request,credential,self.adapter.observe,self._reset)

    def _reset(self,parameters,obs):
        from ray import serve
        if parameters or obs["target"]!=1 or obs["ready"]!=1 or len(obs["replicas"])!=1 or obs["deployed_at"]!=self.adapter.epoch:
            raise ValueError("Reset requires exactly one stable, exclusively owned replica")
        handle=serve.get_deployment_handle(self.cfg["deployment"],app_name=self.cfg["application"])
        handle.reset_prefix_cache.remote().result()
        return {"status":"ENGINE_RETURNED","replica":obs["replicas"][0]["replica_id"],"unix":time.time()}
