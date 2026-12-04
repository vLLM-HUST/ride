"""Independently read actual driver process tables for the four devices in a sealed study."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import time

from operate import BASE,KUBE,ROOT,invoke

sys.path.insert(0,str(ROOT.parent/"study"))
from devices import parse_table


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--expected-run",required=True)
    p.add_argument("--target",type=Path,required=True)
    p.add_argument("--require-idle",action="store_true")
    args=p.parse_args()
    target=json.loads(args.target.read_bytes())
    if target["private_run"]!=args.expected_run:raise ValueError("Different calibrated hardware identity")
    result=invoke([*KUBE,"get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"])
    pods=[p for p in json.loads(result.stdout)["items"] if not p["metadata"].get("deletionTimestamp")]
    observed_ips={p["status"]["podIP"]:p["spec"]["nodeName"] for p in pods if p["status"]["phase"]=="Running"}
    if len(pods)!=4 or observed_ips!={ip:target["node_hosts"][nid] for nid,ip in target["node_ips"].items()}:
        raise ValueError("Physical placement changed")
    def inspect(pod):
        owner,=[o for o in pod["metadata"]["ownerReferences"] if o.get("controller")]
        if owner["uid"]!="d78af184-4292-470a-91a7-1b631a1de800":raise ValueError("Unexpected RayCluster owner")
        name=pod["metadata"]["name"]
        container="ray-head" if pod["metadata"]["labels"]["ray.io/node-type"]=="head" else "ray-worker"
        read_run='import sys,json;print(json.load(open(sys.argv[1]))["run"])'
        scope=[*KUBE,"exec",name,"-c",container,"--"]
        if invoke([*scope,"python3","-c",read_run,BASE+"/active.json"]).stdout.decode().strip()!=args.expected_run:
            raise ValueError("Private Ray generation changed")
        return dict(pod=name,pod_uid=pod["metadata"]["uid"],host=pod["spec"]["nodeName"],ip=pod["status"]["podIP"],
                    **parse_table(invoke([*scope,"npu-smi","info"]).stdout.decode()))
    with ThreadPoolExecutor(max_workers=4) as pool:
        samples=sorted(pool.map(inspect,pods),key=lambda row:(row["host"],row["pci"]))
    if {(s["host"],s["pci"]) for s in samples}!={(r["host"],r["pci"]) for r in target["physical_devices"]}:
        raise ValueError("Physical accelerator identity differs")
    idle=all(not r["processes"] for r in samples)
    print(json.dumps(dict(unix=time.time(),private_run=args.expected_run,study=target["scope"],idle=idle,devices=samples)))
    if args.require_idle and not idle:raise SystemExit(1)


if __name__=="__main__":main()
