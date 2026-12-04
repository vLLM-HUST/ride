"""Audit a one-to-four-and-back measurement only from capacity, physical and request evidence."""
from pathlib import Path
import json
import re


def require(condition,reason):
    if not condition:raise ValueError(reason)


def audit(out):
    read=lambda name:json.loads((out/name).read_bytes())
    state=[read(f"point-{i}.json") for i in range(4)]
    expected=[1,2,4,1]
    physical={}
    initial=read("physical-before.json")
    def ids(items):return {(r["host"],r["pci"],r["uid"]) for r in items}
    require(len(ids(initial))==4 and len({r["host"] for r in initial})==2 and not any(r["processes"] for r in initial),
            "initial hardware or ownership differs")
    for n,point in zip(expected,state):
        s=point["serve"];devices=point["devices"]
        require(s["target"]==s["ready"]==len(s["replicas"])==n and point["available_npu"]==4-n,"target, Ready count or free hardware differs")
        require(ids(devices)==ids(initial),"physical allocation changed")
        live={r["node"] for r in devices if r["processes"]}
        require(len(live)==n and live=={r["node_id"] for r in s["replicas"]} and
                len({r["actor_id"] for r in s["replicas"]})==n and all(r["pid"]>0 and r["state"]=="RUNNING" for r in s["replicas"]),
                "device processes do not match Ready Serve actors")
        for r in devices:
            if r["node"] in live:physical[r["node"]]=[r["host"],r["pci"]]
    app=state[0]["serve"]["application"];dep=state[0]["serve"]["deployment"]
    require(all(x["serve"]["application"]==app and x["serve"]["deployment"]==dep and
                x["serve"]["deployed_at"]==state[0]["serve"]["deployed_at"] for x in state),"application epoch changed")
    actions=[read(f"action-{n}.json") for n in (2,4,1)]
    for receipt,n in zip(actions,[2,4,1]):
        require(receipt["action"]["parameters"]["target"]==n and receipt["receipt"]["result"]["status"]=="ACCEPTED" and
                receipt["receipt"]["result"]["target"]==n and receipt["receipt"]["operation_id"]==receipt["action"]["operation_id"],
                "missing applied controller action")
    work=read("workload.json")
    requests=work["requests"]
    require(len(requests)==16 and len({r["request"] for r in requests})==16 and
            all(r.get("http")==200 and r.get("done") is True and isinstance(r.get("tokens"),dict) and
                r["tokens"].get("completion_tokens")==512 and r["tokens"].get("prompt_tokens",0)>0 and
                r.get("content_chunks",0)>0 and r.get("first") is not None and r.get("end") is not None for r in requests),
            "missing or interrupted stream")
    members={r["replica_id"]:r["node_id"] for r in state[2]["serve"]["replicas"]}
    matcher=re.compile(re.escape(app+"_"+dep)+r" (\S+) (\S+) -- (?:POST \S+ 200|CALL chat OK)")
    routes={}
    for node in read("replica-access.json"):
        for line in node["logs"]:
            found=matcher.search(line)
            if found:
                replica,rid=found.groups()
                require(members.get(replica)==node["node"] and routes.setdefault(rid,replica)==replica,"ambiguous request route")
    require(set(routes)=={r["request"] for r in requests} and set(routes.values())==set(members),"not all four replicas carried requests")
    remaining={r["replica_id"] for r in state[3]["serve"]["replicas"]}
    retired=set(members)-remaining
    require(len(retired)==3 and len(set(members)&remaining)==1,"unexpected surviving replica")
    started=actions[-1]["sent"]
    accepted=actions[-1]["acknowledged"]
    witnessed=[r["request"] for r in requests if routes[r["request"]] in retired and r["first"]<started<=accepted<r["end"]]
    require(witnessed,"no completed in-flight stream on a retired replica at scale-down")
    clean=read("physical-after.json")
    require(ids(clean)==ids(initial) and not any(r["processes"] for r in clean),"physical resources still occupied")
    return dict(action_targets=[2,4,1],ready=expected,successful_streams=len(requests),replica_requests=routes,
                retired_replica_ids=sorted(retired),retired_live_streams=witnessed,hardware=physical)


if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("directory",type=Path);a=p.parse_args()
    print(json.dumps(audit(a.directory),indent=2))
