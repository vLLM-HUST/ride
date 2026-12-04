"""Scoped adapter for the previously implemented LMCache source-retaining copy."""
import hashlib
import json
from pathlib import Path

from ride.sdk import PeerClient


class PrefixCopy:
    def __init__(self, cfg):
        from kv_controller.controller import KVController
        from kv_controller.lmcache import LMCacheProvider

        binding = cfg["lmcache"]
        self.instances = binding["replicas"]
        if len(self.instances) < 2 or not all(
                isinstance(v,dict) and set(v)=={"actor_id","instance_id"} and all(v.values())
                for v in self.instances.values()):
            raise ValueError("Bind each concrete Serve replica and Actor to an LMCache instance")
        names = {r:v["instance_id"] for r,v in self.instances.items()}
        token = Path(binding["token_file"]).read_text().strip()
        if not token:
            raise ValueError("LMCache credential required")
        provider = LMCacheProvider(PeerClient(binding["endpoint"], token=token), revision=binding["revision"],
                                   instances=list(names.values()), chunk_size=binding["chunk_size"],
                                   backend_kind=binding["backend_kind"])
        if not provider.capabilities()["copy"]:
            raise ValueError("UNSUPPORTED: source-retaining prefix copy unavailable")
        identity = hashlib.sha256(json.dumps(binding,sort_keys=True).encode()).hexdigest()
        self.backend = KVController(str(cfg["state_file"])+".prefix",provider,replicas=names,
                                    chunk_size=binding["chunk_size"],backend_identity=identity)

    def execute(self, operation, parameters, observed):
        from kv_controller.controller import validate_tokens

        if set(parameters)!={"source","target","tokens"}:
            raise ValueError("Explicit source, target and token IDs required")
        source,target,tokens = (parameters[k] for k in ("source","target","tokens"))
        validate_tokens(tokens)
        if source==target or {source,target}-self.instances.keys():
            raise ValueError("Expected two distinct bound replicas")
        live = {r["replica_id"]:r["actor_id"] for r in observed["replicas"] if r["state"]=="RUNNING"}
        if any(self.instances[r]["actor_id"] != live.get(r) for r in (source,target)):
            raise ValueError("A bound Serve replica is absent or has been replaced")
        if not self.backend.provider.health([self.instances[r]["instance_id"] for r in (source,target)]):
            raise ValueError("LMCache worker health check failed")
        before = self.backend.lookup(tokens)
        if before.get(source) != len(tokens):
            raise ValueError("Prefix missing at source")
        reply = self.backend.copy(operation,source,target,tokens)
        return dict(status="VERIFIED_PREFIX_COPY",source=source,target=target,
                    target_before=before.get(target),**reply)
