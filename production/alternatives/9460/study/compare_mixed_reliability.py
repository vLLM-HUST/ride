"""One reliability window per candidate; retain failed arrivals and conditional latency denominators."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path


def rows(file):
    return [json.loads(s) for s in file.read_text().splitlines()]


def quantiles(values):
    ordered=sorted(values)
    return {"count":len(ordered),**{"p"+str(k):round(ordered[math.ceil(k*len(ordered)/100)-1],4) if ordered else None for k in (50,95,99)}}


def summarize(root):
    plan=json.loads((root/"mixed-plan.json").read_bytes())
    target=json.loads((root/"mixed-target.json").read_bytes())
    trace_blob=(root/"mixed.jsonl").read_bytes()
    if hashlib.sha256(trace_blob).hexdigest()!=plan["trace"]:raise ValueError("trace hash differs")
    trace={r["program_id"]:r for r in (json.loads(s) for s in trace_blob.splitlines())}
    programs=rows(root/"mixed-run/traffic/programs.jsonl")
    completed={r["program_id"]:r for r in programs}
    if set(trace)!=set(completed) or len(completed)!=len(programs):raise ValueError("incomplete or duplicated denominator")
    reqs=rows(root/"mixed-run/traffic/requests.jsonl")
    expected={(pid,i) for pid,s in trace.items() for i in range(s["rounds"])}
    observed={(r["program_id"],r["round"]):r for r in reqs}
    if len(observed)!=len(reqs) or not observed.keys()<=expected:
        raise ValueError("duplicate or unexpected scheduled turn")
    good={k:r for k,r in observed.items() if r["outcome"]=="ok" and r["output_text"] and min(r["input_tokens"],r["output_tokens"])>0}
    turn_outcomes={k:(observed[k]["outcome"] if k in observed else "not_observed") for k in expected}
    whole={}
    for kind in ("chat","program"):
        tasks=[r for r in programs if r["kind"]==kind]
        calls=[r for r in reqs if trace[r["program_id"]]["kind"]==kind]
        valid=[r for r in calls if (r["program_id"],r["round"]) in good]
        finished=[r for r in tasks if r["outcome"]=="completed"]
        whole[kind]=dict(arrivals=len(tasks),finished=len(finished),met_deadline=sum(bool(t["deadline_met"]) for t in finished),
            observed_requests=len(calls),valid_generations=len(valid),task_outcomes=dict(Counter(r["outcome"] for r in tasks)),
            arrival_to_first_token_seconds=quantiles([r["first_token"]-r["arrival"] for r in valid]),
            completion_seconds=quantiles([r["terminal_at"]-r["arrived_at"] for r in finished]),
            valid_output_tokens=sum(r["output_tokens"] for r in valid))
    knobs={k:plan[k] for k in ("calibration_contract","trace","length","drain","deadline","hooks")}
    same={k:target[k] for k in ("hardware_profile","private_run","node_hosts","physical_devices","model_lock_sha256","tokenizers")}
    return dict(target=same,protocol=knobs,scope=target["scope"],summary=whole,good=good,turns=turn_outcomes,tasks={pid:t["outcome"] for pid,t in completed.items()})


def compare(before,after):
    old,new=(summarize(p) for p in (before,after))
    if old["target"]!=new["target"] or old["protocol"]!=new["protocol"]:
        raise ValueError("hardware, model, tokenizer, or control/traffic protocol differs")
    common=old["good"].keys() & new["good"].keys()
    diff=[(new["good"][k]["first_token"]-new["good"][k]["arrival"]) -
          (old["good"][k]["first_token"]-old["good"][k]["arrival"]) for k in common]
    def transitions(field):
        a,b=old[field],new[field]
        if a.keys()!=b.keys():raise ValueError("frozen paired denominators differ")
        counts=Counter((a[t],b[t]) for t in a)
        return [dict(previous=x,candidate=y,count=counts[x,y]) for x,y in sorted(counts)]
    return dict(pairing="frozen program_id for tasks; (program_id, zero-based round) for turns",
                task_outcome_transitions=transitions("tasks"),turn_outcome_transitions=transitions("turns"),
                scope="single reliability window per version, descriptive",trace=old["protocol"]["trace"],duration_seconds=old["protocol"]["length"],
                previous=dict(study=old["scope"],results=old["summary"]),candidate=dict(study=new["scope"],results=new["summary"]),
                common_successful_request_delta_TTFT_seconds=quantiles(diff),
                previous_only_successful_requests=len(old["good"].keys()-common),candidate_only_successful_requests=len(new["good"].keys()-common))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("previous",type=Path);p.add_argument("candidate",type=Path)
    args=p.parse_args();print(json.dumps(compare(args.previous,args.candidate),indent=2))
