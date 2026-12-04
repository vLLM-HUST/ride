"""Collect pod and kubelet observations for this four-NPU reservation until the two-host shape is stable."""
import json
import subprocess
import sys
import time
from datetime import datetime,timezone
from pathlib import Path

NS="coder-workspaces"
RAY="ray-admin-myc-ride-prod-260"
UID="d78af184-4292-470a-91a7-1b631a1de800"
HOST="host-192-168-0-4"


def get(args):
    return json.loads(subprocess.check_output(["ssh","-o","BatchMode=yes","-o","LogLevel=ERROR","npc-tohk-209","kubectl",*args],timeout=12))


def observe():
    kube=get(["-n",NS,"get","pods","-l","ray.io/cluster="+RAY,"-o","json"])
    node=get(["get","node",HOST,"-o","json"])
    fs=get(["get","--raw=/api/v1/nodes/"+HOST+"/proxy/stats/summary"])["node"]["runtime"]["imageFs"]
    rows=[]
    for p in kube["items"]:
        if p["metadata"].get("deletionTimestamp"):continue
        if not any(r.get("controller") and r["uid"]==UID for r in p["metadata"]["ownerReferences"]):
            raise RuntimeError("foreign RayCluster")
        rows.append(dict(name=p["metadata"]["name"],uid=p["metadata"]["uid"],host=p["spec"].get("nodeName"),
                     ready=any(c["type"]=="Ready" and c["status"]=="True" for c in p["status"].get("conditions",[])),
                     phase=p["status"]["phase"],ip=p["status"].get("podIP"),
                     init=[c.get("state") for c in p["status"].get("initContainerStatuses",[]) if not c.get("ready")]))
    pressure,=[c["status"] for c in node["status"]["conditions"] if c["type"]=="DiskPressure"]
    return dict(at=datetime.now(timezone.utc).isoformat(),pods=rows,pressure=pressure,available=fs["availableBytes"],capacity=fs["capacityBytes"])


if __name__=="__main__":
    path=Path(sys.argv[1])
    with path.open("x") as out:
        stable=0
        for i in range(360):
            try:row=observe()
            except Exception as e:row=dict(error=type(e).__name__)
            print(json.dumps(row),file=out,flush=True)
            ready=[p["host"] for p in row.get("pods",[]) if p["ready"]]
            stable=stable+1 if sorted(ready)==sorted([HOST]*2+["host-192-168-0-5"]*2) and row["pressure"]=="False" else 0
            if stable>=3:sys.exit(0)
            time.sleep(10)
        sys.exit(1)
