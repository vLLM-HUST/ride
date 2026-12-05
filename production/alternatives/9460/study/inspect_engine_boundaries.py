"""Quantify observed queue residue near hardware readbacks, retaining unknown and ambiguous boundaries."""
import argparse
import bisect
import gzip
import hashlib
import json
from pathlib import Path

QUEUE=["num_requests_running","num_requests_waiting"]
def boundary(snapshots,times,when,ready,app,dep,side,tolerance):
    lo=bisect.bisect_left(times,when-tolerance if side=="before" else when)
    hi=bisect.bisect_right(times,when if side=="before" else when+tolerance)
    for point in sorted(snapshots[lo:hi],key=lambda r:abs(r["observed"]-when)):
        selected={r["replica_id"]:r for r in point["replicas"] if (r["application"],r["deployment"])==(app,dep)}
        if set(selected)!=set(ready) or any(selected[k]["actor_id"]!=r["actor_id"] for k,r in ready.items()):continue
        values={};evidence={}
        for k,r in selected.items():
            node=point["observations"].get(r["node_id"],{})
            lines=[v for v in node.get("metrics",[]) if v["replica"]==k]
            metrics={};source=[]
            for series in lines:
                name=series["metric"]
                if name.startswith("ray_ride_vllm_"):
                    metrics[name.removeprefix("ray_ride_vllm_")]=float(series["raw"].rsplit(maxsplit=1)[1])
                    source.append(series["raw"])
            if "sampled_at_seconds" in metrics and -2<=point["finished"]-metrics["sampled_at_seconds"]<=30:
                if all(n in metrics for n in QUEUE):values[k]={n:metrics[n] for n in QUEUE}
            evidence[k]=dict(actor=r["actor_id"],worker=r["worker_id"],raw=source)
        state=("OBSERVED_NONZERO" if any(sum(v.values())>0 for v in values.values()) else
               "OBSERVED_ZERO" if len(values)==len(ready) and ready else "UNKNOWN")
        return dict(state=state,sampled_at=point["observed"],boundary=when,offset_s=point["observed"]-when,queues=values,source=evidence)
    return dict(state="UNKNOWN",boundary=when,reason="no matching same-actor sample in the time range")


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("directory",type=Path)
    p.add_argument("--tolerance",type=float,default=25)
    a=p.parse_args();base=a.directory;timeline=base/"engine-timeline.jsonl.gz"
    with gzip.open(timeline,"rt") as f:points=sorted(map(json.loads,f),key=lambda r:r["observed"])
    times=[r["observed"] for r in points];results=[]
    for path in sorted((base/"window-originals").glob("*/*/run.json")):
        group,key=path.parent.parent.name,path.parent.name
        meta=json.loads(path.read_bytes());row=dict(group=group,key=key)
        for edge in ("before","after"):
            receipt=path.parent/(edge+".json")
            if not receipt.exists():continue
            state=json.loads(receipt.read_bytes());rs={r["replica_id"]:r for r in state["replicas"] if r["state"]=="RUNNING"}
            row[edge]=boundary(points,times,state["time"],rs,meta["application"],meta["deployment"],edge,a.tolerance)
        results.append(row)
    print(json.dumps(dict(tolerance_seconds=a.tolerance,windows=len(results),timeline_sha256=hashlib.sha256(timeline.read_bytes()).hexdigest(),
                          note="Snapshots nearest to a boundary are observations at the stated offsets, not continuous guarantees.",results=results)))


if __name__=="__main__":main()
