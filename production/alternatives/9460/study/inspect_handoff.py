"""Reconcile both client streams and Ray worker observations against the actual capacity actions."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def check(ok, issue):
    if not ok:
        raise ValueError(issue)


def percentile(values, q):
    return sorted(values)[math.ceil(len(values)*q)-1]


def inspect(root):
    operations = rows(root / "capacity.jsonl")
    requests = sorted(rows(root / "requests.jsonl"), key=lambda r:r["index"])
    telemetry = rows(root / "telemetry.jsonl")
    sequence=[a["operation"] for a in operations]
    if sequence != ["capacity.up", "capacity.down"]:
        target=json.loads((root/"mixed-target.json").read_bytes())
        hosts=target["node_hosts"]
        actions=[dict(operation=a["operation"],replicas=[dict(replica=r["replica_id"],actor=r["actor_id"],
                     node=r["node_id"],host=hosts[r["node_id"]]) for r in a["source"]["after"]["replicas"]
                     if r["state"]=="RUNNING"]) for a in operations]
        return dict(status="FAIL",error="missing scale round trip",actions=actions,
                    request_outcomes=dict(Counter((r["arm"]+":"+r["outcome"]) for r in requests)),
                    telemetry_states=dict(Counter(r.get("engine",{}).get("telemetry_state","unavailable") for r in telemetry)))

    physical = [{"before":s["source"]["before"],"after":s["source"]["after"]} for s in operations]
    def members(state):
        return {r["actor_id"] for r in state["replicas"] if r["state"]=="RUNNING"}
    original, doubled, prior, final = [members(state) for interval in physical for state in interval.values()]
    check(len(original)==len(final)==1 and len(doubled)==2 and original<doubled and prior==doubled and final<doubled,
          "scope changes did not form a physical 1-2-1")
    node_hosts=json.loads((root/"mixed-target.json").read_bytes())["node_hosts"]
    expanded_hosts={node_hosts[r["node_id"]] for r in physical[0]["after"]["replicas"] if r["state"]=="RUNNING"}
    check(len(expanded_hosts)==2, "increased capacity did not span two physical hosts")
    check(len({s[k]["deployed_at"] for s in physical for k in ("before","after")})==1,"model application epoch changed")
    check(bool(requests) and [r["index"] for r in requests]==list(range(len(requests))),"lost or duplicated arrival")
    good=[r for r in requests if r["status"]==200 and r.get("done") and r.get("usage",{}).get("completion_tokens",0)>0
          and r.get("usage",{}).get("prompt_tokens",0)>0 and r.get("first_token") is not None and
          r["start"]<=r["first_token"]<=r["end"] and r["outcome"]=="ok"]
    check(all(r["arm"]==("native","request")[r["index"]%2] for r in requests),"arm assignment changed")
    required={"ray_ride_vllm_"+s for s in ("num_requests_running","num_requests_waiting","kv_cache_usage_perc","sampled_at_seconds")}
    samples=[]
    for row in telemetry:
        if "physical" not in row: continue
        workers=row["physical"]["workers"]
        if {r["actor_id"] for r in workers}!=doubled or len(workers)!=2:continue
        def fresh(worker):
            v=worker["values"]
            return (set(v)==required and all(math.isfinite(z) and z>=0 for z in v.values()) and
                    0<=v["ray_ride_vllm_kv_cache_usage_perc"]<=1 and
                    -2<=row["unix"]-v["ray_ride_vllm_sampled_at_seconds"]<=30)
        surviving=[w for w in workers if fresh(w)]
        if {s["actor_id"] for s in surviving}==original and len(surviving)==1:
            samples.append(row)
    report={}
    for arm in ("native","request"):
        completed=[r for r in good if r["arm"]==arm]
        overlaps=[r for r in completed if any(abs(r["start"]-s["offset"])<=1.1 for s in samples)]
        report[arm]=dict(scheduled=sum(r["arm"]==arm for r in requests),generated=len(completed),
                         transition_indices=[r["index"] for r in overlaps],
                         scheduled_ttft_p95_ms=percentile([(r["first_token"]-r["scheduled"])*1000 for r in completed],.95) if completed else None)
    ok=bool(samples and len(good)==len(requests) and all(r["transition_indices"] for r in report.values()))
    waiting=[s for s in samples if s["engine"].get("telemetry_state")=="WAITING_FOR_NEW_REPLICA_METRICS" and
             s["routing"].get("waiting_for_replica_metrics",0)>0]
    waiting_requests=[r["index"] for r in good if r["arm"]=="request" and
                      any(r["start"]<=s["offset"]<=r["first_token"] for s in waiting)]
    return dict(status="PASS" if ok else "FAIL",arms=report,positive_queue_samples=len(waiting),
                successful_request_calls_overlapping_queue_before_first_token=waiting_requests,previous_actor=sorted(original),expanded_actors=sorted(doubled),
                final_actor=sorted(final),expanded_hosts=sorted(expanded_hosts),scope_observations=len(telemetry),one_fresh_survivor_offsets=[s["offset"] for s in samples],
                queue_state_samples=dict(Counter(r["engine"].get("telemetry_state") for r in samples)),
                max_observed_queue=max((r["routing"].get("waiting_for_replica_metrics",0) for r in samples),default=0),
                failed_indices=[r["index"] for r in requests if r not in good])


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("handoff",type=Path)
    args=p.parse_args()
    try:
        result=inspect(args.handoff)
    except (OSError,ValueError,KeyError,IndexError) as e:
        result=dict(status="FAIL",error=str(e))
    print(json.dumps(result,indent=2))
    raise SystemExit(0 if result["status"]=="PASS" else 2)
