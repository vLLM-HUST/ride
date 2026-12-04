"""Read the Serve control API, real Ray actors and engine HTTP independently of Job stdout."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import urllib.request

from serve_qwen import APP, DASHBOARD, MODEL, PORT, SCOPE, check, dashboard, event, model_request, owner_receipt


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--gcs",required=True)
    args=p.parse_args()
    os.environ.update(RAY_ADDRESS=args.gcs,RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=(SCOPE/"management/ray.token").read_text().strip())
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from ray.util.state import get_actor
    ray.init(address=args.gcs,namespace=APP)
    owner=json.loads(owner_receipt().read_text())
    app=dashboard()["applications"][APP]
    check(ray.__version__=="2.60.0" and owner["gcs"]==args.gcs and app["last_deployed_time_s"]==owner["deployed"]
          and app["status"]=="RUNNING","release binding mismatch")
    deployments=app["deployments"]
    candidates=[(name,dep) for name,dep in deployments.items() if name.startswith("LLMServer:")]
    check(len(candidates)==1,"unexpected model deployment")
    name,dep=candidates[0]
    replicas=dep["replicas"]
    check(dep["target_num_replicas"]==len(replicas)==1 and replicas[0]["state"]=="RUNNING","expected one Ready model replica")
    rep=replicas[0]
    actor=get_actor(rep["actor_id"])
    check(actor.state=="ALIVE" and actor.node_id==rep["node_id"] and actor.pid==rep["pid"],"Serve/GCS actor mismatch")
    event("INDEPENDENT_REPLICA",{"application":APP,"deployment":name,
          "replica":rep["replica_id"],"epoch":owner["deployed"],"actor":actor.actor_id,"node":actor.node_id,"pid":actor.pid})
    for streaming in (False,True):
        model_request(streaming)
    @ray.remote(num_cpus=0)
    def npu_result():
        output=subprocess.run(["npu-smi","info"],capture_output=True,text=True,check=True).stdout
        return {"node":ray.get_runtime_context().get_node_id(),"hostname":socket.gethostname(),"npu_smi":output}
    sample=ray.get(npu_result.options(scheduling_strategy=NodeAffinitySchedulingStrategy(actor.node_id,False)).remote(),timeout=35)
    check(sample["node"]==actor.node_id and "No running processes found" not in sample["npu_smi"],"missing active NPU process")
    event("PHYSICAL_DEVICE",sample)


if __name__=="__main__":
    main()
