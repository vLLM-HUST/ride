"""Read only the four named workspace Pods through the authorized 9460 gateway."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime
import hashlib
import json
from pathlib import Path
import shlex
import subprocess

NS = "coder-workspaces"
OWNER = "ray-admin-myc-ride-prod-260"


def call(argv):
    result=subprocess.run(["ssh","-o","BatchMode=yes","-o","ConnectTimeout=8","npc-tohk-209",shlex.join(argv)],
                          capture_output=True,timeout=30)
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace")[:400])
    return result.stdout


def capture(out):
    out.mkdir(mode=0o700,parents=True,exist_ok=False)
    command=["kubectl","-n",NS,"get","pods","-l","ray.io/cluster="+OWNER,"-o","json"]
    data=json.loads(call(command))
    pods=[]
    for p in data["items"]:
        meta,spec,status=p["metadata"],p["spec"],p["status"]
        assert meta["namespace"]==NS and meta["name"].startswith(OWNER+"-")
        containers=[dict(name=c["name"],resources={"limits":c.get("resources",{}).get("limits",{})}) for c in spec["containers"]]
        pods.append(dict(metadata={k:meta[k] for k in ("uid","namespace","name")},
                         spec=dict(nodeName=spec["nodeName"],containers=containers),
                         status={k:status[k] for k in ("podIP","phase")}))
    assert len(pods)==4
    (out/"npu-pods.json").write_text(json.dumps(dict(items=pods,unix=datetime.datetime.now(datetime.timezone.utc).isoformat()),indent=2)+"\n")
    def inventory(p):
        pod=p["metadata"]["name"]
        container,=[c["name"] for c in p["spec"]["containers"] if c["resources"]["limits"].get("huawei.com/Ascend910")=="1"]
        base=["kubectl","-n",NS,"exec",pod,"-c",container,"--"]
        raw=call(base+["npu-smi","info"])
        (out/(pod+".smi")).write_bytes(raw)
        mapping=call(base+["npu-smi","info","-m"])
        (out/(pod+".mapping")).write_bytes(mapping)
        return dict(host=p["spec"]["nodeName"],pod=pod,sha256=hashlib.sha256(raw).hexdigest(),
                    mapping_sha256=hashlib.sha256(mapping).hexdigest(),commands=[base+["npu-smi","info"],base+["npu-smi","info","-m"]])
    with ThreadPoolExecutor(max_workers=4) as pool:
        results=list(pool.map(inventory,pods))
    (out/"commands.json").write_text(json.dumps(dict(query=command,workers=results),indent=2)+"\n")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("output",type=Path)
    capture(parser.parse_args().output)
