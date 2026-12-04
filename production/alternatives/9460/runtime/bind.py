"""Read a scoped Kubernetes resource and bind the operator receipt to its four Ready Ray pods."""
import argparse
import json
import subprocess

NAMESPACE="coder-workspaces"
CLUSTER="ray-admin-myc-ride-prod-260"
ORIGINAL_UID="d78af184-4292-470a-91a7-1b631a1de800"

def get(args):
    return json.loads(subprocess.check_output(["ssh","-o","BatchMode=yes","npc-tohk-209",
        "kubectl","-n",NAMESPACE,"get",*args,"-o","json"]))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--require-cross-node",action="store_true")
    a=p.parse_args()
    cluster=get(["raycluster",CLUSTER])["metadata"]
    uid=cluster["uid"]
    if uid!=ORIGINAL_UID or cluster["labels"].get("coder.owner")!="admin":
        raise ValueError("Unexpected RayCluster owner or resource UID")
    rows={}
    for pod in get(["pods","-l","ray.io/cluster="+CLUSTER])["items"]:
        if pod["metadata"].get("deletionTimestamp"):continue
        if not any(r.get("uid")==uid and r.get("controller") for r in pod["metadata"]["ownerReferences"]):raise ValueError("Pod owner differs")
        state=pod["status"]
        if state.get("phase")!="Running" or not any(c["type"]=="Ready" and c["status"]=="True" for c in state["conditions"]):
            raise ValueError("Pod is not Ready")
        role=pod["metadata"]["labels"]["ray.io/node-type"]
        if role not in ("head","worker"):raise ValueError("Unexpected node role")
        ray=[c for c in pod["spec"]["containers"] if c["name"] in ("ray-head","ray-worker")]
        if len(ray)!=1 or ray[0]["resources"]["limits"].get("huawei.com/Ascend910")!="1":
            raise ValueError("Require one allocated NPU per Ray pod")
        rows[state["podIP"]]={"pod":pod["metadata"]["name"],"uid":pod["metadata"]["uid"],"host":pod["spec"]["nodeName"],"role":role,"image":ray[0]["image"]}
    heads=[ip for ip,r in rows.items() if r["role"]=="head"]
    hosts={r["host"] for r in rows.values()}
    if len(rows)!=4 or len(heads)!=1 or (a.require_cross_node and len(hosts)<2):raise ValueError("Required four-NPU topology did not materialize")
    print(json.dumps({"owner":"admin","raycluster":CLUSTER,"uid":uid,"head":heads[0],"hosts":sorted(hosts),"nodes":rows},indent=2))


if __name__=="__main__":main()
