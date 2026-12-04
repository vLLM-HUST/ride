"""Read cluster identity and resource vacancy immediately before installing a capsule."""
import json
import os
from pathlib import Path
import socket
import sys

def inspect(run):
    root=Path("/workspace/home/ride-production-260")
    active=json.loads((root/"active.json").read_bytes())
    if (active["run"]!=run or active["dashboard"]!="http://127.0.0.1:18675"
            or Path(active["token_file"])!=root/"management/ray.token"):
        raise ValueError("different private Ray generation")
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=Path(active["token_file"]).read_text().strip(),RAY_ADDRESS=active["gcs"])
    import ray
    import requests
    ray.init(address=active["gcs"],logging_level="ERROR")
    nodes={n["NodeID"]:n["NodeManagerAddress"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU")==1}
    free=ray.available_resources().get("NPU",0)
    if len(nodes)!=4 or free!=4 or ray.get_runtime_context().gcs_address!=active["gcs"]:
        raise ValueError("four idle NPU nodes in the dedicated Ray cluster are required")
    with requests.Session() as http:
        http.trust_env=False
        http.headers["Authorization"]="Bearer "+os.environ["RAY_AUTH_TOKEN"]
        res=http.get(active["dashboard"]+"/api/serve/applications/",timeout=8)
        res.raise_for_status()
        if res.json()["applications"]:
            raise ValueError("unrelated Serve applications present")
        jobs=http.get(active["dashboard"]+"/api/jobs/",timeout=8)
        jobs.raise_for_status()
        foreign=[r["submission_id"] for r in jobs.json() if r.get("submission_id") and r["status"] in ("PENDING","RUNNING")]
        if foreign:
            raise ValueError("submitted Jobs are still active: "+str(foreign))
    with socket.socket() as probe:
        probe.settimeout(2)
        if probe.connect_ex(("127.0.0.1",18676))==0:
            raise ValueError("RIDE management port occupied")
    return dict(run=run,gcs=active["gcs"],scope=active["scope"],nodes=nodes,available_npu=free,applications={},submitted_jobs=[])

if __name__=="__main__":
    print(json.dumps(inspect(sys.argv[1])))
