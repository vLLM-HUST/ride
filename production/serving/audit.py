"""Reconcile one ingress against Serve access logs and report paired framework costs."""
import argparse
import json
import re
from collections import Counter
from pathlib import Path
from statistics import median

from measure import F, check, digest, freeze, read, records, scoped, summary, write


def access_counts(sources, application, deployment, requests, ready):
    pattern=re.compile(re.escape(application+"_"+deployment)+r" (\S+) (\S+) -- (?:POST \S+ 200|CALL chat OK)")
    assignments={}
    for server in sources:
        for line in server["logs"]:
            match=pattern.search(line)
            if not match or match[2] not in requests:continue
            replica,request=match.groups()
            check(replica in ready and server["node"] in {ready[replica]["node_id"],ready[replica].get("node_ip")},
                  "request attributed to an unexpected node or replica")
            check(assignments.setdefault(request,replica)==replica,"multiple replicas served one request")
    check(assignments.keys()==requests,"unmatched client request IDs in server access logs")
    return dict(Counter(assignments.values()))


def batch(root, item):
    folder=root/item["key"]
    meta=read(folder/"run.json")
    check(meta["binding"]==digest(root/"binding.json") and all(meta[k]==v for k,v in item.items()),"frozen configuration differs")
    summary_row=summary(folder)
    before,after=[read(folder/f) for f in ("before.json","after.json")]
    check(before["epoch"]==after["epoch"] and before["target"]==after["target"]==item["replicas"],"unstable deployment")
    ready={r["replica_id"]:r for r in before["replicas"] if r["state"]=="RUNNING"}
    check(len(ready)==item["replicas"] and set(ready)=={r["replica_id"] for r in after["replicas"] if r["state"]=="RUNNING"},"ready membership mismatch")
    requests={r["request"] for r in records(folder/"requests.jsonl") if r["outcome"]=="ok"}
    counts=access_counts(read(folder/"replica-access.json")["servers"],meta["application"],meta["deployment"],requests,ready)
    bound=read(root/"binding.json")
    npu=bound.get("hardware_profile")=="9460-ascend"
    if npu:
        from ascend import verified_batch_hosts
        hosts=verified_batch_hosts(folder,meta,bound)
        used={hosts[ready[r]["node_id"]] for r in counts}

    resource=records(folder/"resources.jsonl")
    if npu:
        check(all(r.get("accelerator")=="NPU" and set(r["nodes"])==set(hosts) for r in resource),"NPU observations incomplete")
    span=resource[-1]["unix"]-resource[0]["unix"]
    check(span>=item["arrival_seconds"]+item["drain_seconds"]-3,"short resource accounting window")
    reserved_seconds=0.
    for current,nxt in zip(resource,resource[1:]):
        interval=nxt["unix"]-current["unix"]
        check(0 < interval <= 8 and current["total"]==4,"incomplete hardware time samples")
        reserved=current["total"]-current["available"]
        check(reserved==item["replicas"],"other GPU allocations or unexpected replica cost")
        reserved_seconds+=reserved*interval
    cost={"npu_seconds" if npu else "gpu_seconds":reserved_seconds}
    if npu:
        cost["observed_physical_hosts"]=sorted(used)
    return dict(**item,**summary_row,start=meta["unix"],endpoint=meta["endpoint"],counts=counts,**cost)


def audit(root, manifest_sha):
    path=root/"frozen.json"
    check(digest(path)==manifest_sha and freeze(root)==read(path),"manifest or calibration changed")
    data=read(path); jobs=data["jobs"]
    batches=[batch(root,item) for item in jobs]
    check(all(a["start"]+a["arrival_seconds"]+a["drain_seconds"] <= b["start"]+2 for a,b in zip(batches,batches[1:])),"interleaving differs from frozen order")
    by_key={(b["arm"],b["replicas"],b["seed"],b["rate"]):b for b in batches}
    capacities=[];scaling=[];overheads=[]
    rates=[data["base_rate"]*r for r in F["rate_grid_multipliers"]]
    for arm in F["arms"]:
        for seed in F["seeds"]:
            for n in F["replicas"]:
                series=[by_key[arm,n,seed,rate] for rate in rates]
                endpoints={r["endpoint"] for r in series}
                check(len(endpoints)==1,"single ingress identity changed during a ladder")
                passed=[]
                for point in series:
                    if not point["sustainable"]:break
                    passed.append(point)
                check(passed and len(passed)<len(series),"capacity unbracketed: "+str((arm,n,seed)))
                at_capacity=passed[-1]
                balanced=(len(at_capacity["counts"])==n and min(at_capacity["counts"].values())/at_capacity["completed"]>=F["minimum_replica_fraction"])
                if "npu_seconds" in at_capacity:
                    from ascend import crosses_hosts
                    balanced=balanced and crosses_hosts(n,at_capacity["observed_physical_hosts"])
                capacities.append(dict(arm=arm,seed=seed,replicas=n,rate=at_capacity["rate"],
                                       goodput=at_capacity["goodput"],balanced=balanced))
    for arm in ("ray-default","ride-off"):
        ratios={2:[],4:[]}; shares=[]
        for seed in F["seeds"]:
            selected={r["replicas"]:r for r in capacities if r["arm"]==arm and r["seed"]==seed}
            shares.append(all(r["balanced"] for r in selected.values()))
            for n in (2,4):ratios[n].append(selected[n]["goodput"]/selected[1]["goodput"])
        scaling.append(dict(arm=arm,two_over_one=ratios[2],four_over_one=ratios[4],distributed=all(shares),
                            passed=all(shares) and median(ratios[2])>=F["min_capacity_gain_2_over_1"]
                            and median(ratios[4])>=F["min_capacity_gain_4_over_1"]
                            and median(a/b for a,b in zip(ratios[4],ratios[2]))>1))
    for arm in F["arms"][1:]:
        for multiplier in (0.3,0.8):
            unit="npu_seconds" if "npu_seconds" in batches[0] else "gpu_seconds"
            changes={"end_p95":[],"ttft_p95":[],"tpot_p95":[],"goodput":[],unit:[]}
            for seed in F["seeds"]:
                native=by_key["ray-default",1,seed,data["base_rate"]*multiplier]
                candidate=by_key[arm,1,seed,data["base_rate"]*multiplier]
                for k in changes:
                    check(native[k] and candidate[k] is not None, "cannot compare failed batch")
                    changes[k].append(100*(candidate[k]/native[k]-1))
            med={k:median(v) for k,v in changes.items()}
            budget=F["low_p95_max_overhead_pct"] if multiplier==0.3 else F["high_p95_max_overhead_pct"]
            within=(med["end_p95"]<=budget and med["goodput"]>=-F["high_goodput_max_loss_pct"])
            overheads.append(dict(arm=arm,multiplier=multiplier,paired=changes,medians=med,within_framework_budget=within))
    return dict(batches=batches,capacity=capacities,scaling=scaling,overhead=overheads,
                framework_budget_met=all(v["within_framework_budget"] for v in overheads if v["arm"] in ("ride-off","ride-noop")),
                policy_performance="NOT EVALUATED")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("root",type=Path);parser.add_argument("manifest_sha256")
    a=parser.parse_args()
    root=scoped(a.root)
    result=audit(root,a.manifest_sha256)
    report=root/"production-audit.json"
    if report.exists():check(read(report)==result,"existing formal audit differs")
    else:write(report,result)
    print(json.dumps(dict(scaling=result["scaling"],framework_budget_met=result["framework_budget_met"])))
    if not result["framework_budget_met"] or not all(v["passed"] for v in result["scaling"]):raise SystemExit(3)
