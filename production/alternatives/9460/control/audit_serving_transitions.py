"""Join real HTTP failures and time to first token with contemporaneous worker and control readbacks."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def rank(values,q):
    return sorted(values)[math.ceil(q*len(values))-1] if values else None


def state(row):
    required={"ray_ride_vllm_"+n for n in ("num_requests_running","num_requests_waiting","kv_cache_usage_perc","sampled_at_seconds")}
    return dict(offset=row["offset"],telemetry_healthy=row.get("telemetry_healthy"),
                telemetry_error=row.get("telemetry_error"),member=row.get("member"),sample_error=row.get("observation_error"),
                workers=[dict(replica=r["replica_id"],worker=r["worker_id"],node=r["node_id"],age=r["age"],
                              fresh=r["age"] is not None and -2<=r["age"]<=30 and required==set(r["gauges"]),
                              running=r["gauges"].get("ray_ride_vllm_num_requests_running"))
                         for r in row.get("engine",[])])


def inspect(root,samples):
    traffic=root/"mixed-run/traffic"
    requests=lines(traffic/"requests.jsonl")
    programs={r["program_id"]:r for r in lines(traffic/"programs.jsonl")}
    start=json.loads((traffic/"run.json").read_bytes())["started_unix"]
    effects=lines(root/"mixed-run/effects.jsonl")
    good=[r for r in requests if r["outcome"]=="ok" and programs[r["program_id"]]["kind"]=="chat"]
    chat_requests={r["program_id"]:r for r in requests if programs[r["program_id"]]["kind"]=="chat"}
    summary=[]
    for name in ("capacity.up","replica.replace","capacity.down"):
        matching=[r for r in effects if r["operation"]==name]
        if not matching:continue
        event,=matching
        rows=sorted((r for r in samples if r["event"]==name),key=lambda r:r["offset"])
        t0,t1=event["start"]-start,event["end"]-start
        by_window={}
        for group,a,b in (("before",t0-30,t0),("transition",t0,t1),("after",t1,t1+30)):
            latency=[(r["first_token"]-r["arrival"])*1000 for r in good if a<=r["arrival"]<b and r.get("first_token") is not None]
            by_window[group]=dict(successful_chat=len(latency),ttft_median_ms=rank(latency,.5),ttft_p95_ms=rank(latency,.95))
        failed=[]
        for p in programs.values():
            if p["kind"]!="chat" or "500 Internal Server Error" not in str(p.get("error")):continue
            at=p["terminal_at"]
            if at<t0-5 or at>t1+30:continue
            before=[r for r in rows if 0<=at-r["offset"]<=2]
            after=[r for r in rows if 0<=r["offset"]-at<=2]
            failed.append(dict(program=p["program_id"],request_id=chat_requests[p["program_id"]]["request_id"],arrived=p["arrived_at"],http_500_at=at,
                               before=state(before[-1]) if before else None,after=state(after[0]) if after else None))
        summary.append(dict(operation=name,start=t0,end=t1,successful_action="effect" in event and "error" not in event,
                            samples=len(rows),unknown_observations=sum("observation_error" in r for r in rows),
                            unready_samples=[state(r) for r in rows if r.get("telemetry_healthy") is False],
                            chat_failures=failed,chat_ttft=by_window))
    return dict(arrivals=len(programs),requests=len(requests),program_outcomes=dict(Counter(p["outcome"] for p in programs.values())),
                program_release_409=[p["program_id"] for p in programs.values() if "409 Conflict" in str(p.get("error"))],
                transitions=summary)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("root",type=Path)
    p.add_argument("samples",type=Path,nargs="+")
    a=p.parse_args()
    print(json.dumps(inspect(a.root,[row for f in a.samples for row in lines(f)]),indent=2))
