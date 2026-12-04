"""Read private package and patched entrypoint identities through the actual Ray workers."""
import hashlib
import json
import os
from pathlib import Path

root=Path("/workspace/home/ride-production-260")
active=json.loads((root/"active.json").read_text())
os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=(root/"management/ray.token").read_text().strip())
import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
ray.init(address=active["gcs"],logging_level="ERROR")
@ray.remote(num_cpus=0,max_retries=0)
def attest():
    import importlib.metadata as md
    import socket,sys
    from ride.sdk import RideClient
    import ray
    packages={p:md.version(p) for p in ("ray","ride-control-plane","ride-serve-kv-mod","ride-instance-controller",
        "vllm-hust-thunderagent-controller","vllm","vllm-ascend","torch","torch-npu","transformers","fastapi")}
    plugins={p.name:p.value for p in md.entry_points(group="ride.controllers")}
    src=Path(ray.__file__).parent/"llm/_internal/serve/core/ingress/ingress.py"
    return dict(pod=socket.gethostname(),ip=ray.util.get_node_ip_address(),python=sys.executable,
                packages=packages,sdk=RideClient.__module__,plugins=plugins,ingress_sha256=hashlib.sha256(src.read_bytes()).hexdigest())
nodes=[n for n in ray.nodes() if n["Alive"]]
rows=ray.get([attest.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in nodes])
for r in rows:
    if (r["ingress_sha256"]!="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
            or r["packages"]["ray"]!="2.60.0" or r["packages"]["ride-control-plane"]!="0.3.5rc2"
            or r["packages"]["ride-serve-kv-mod"]!="0.1.2rc4" or not {"instance-serve-scaling","serve-kv","request-throttling-managed"}<=set(r["plugins"])):
        raise ValueError("Worker runtime identity mismatch: "+str(r))
if len({r["ip"] for r in rows})!=4:raise ValueError("Four independent workers required")
print(json.dumps(rows,indent=2))
