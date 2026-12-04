"""Independent, read-only audit of raw hooks, traffic and the frozen mixed plan."""
from collections import Counter
import argparse
import hashlib
import json
import math
from pathlib import Path

ACTIONS = ("request.hold_and_release", "capacity.up", "kv.reset", "mod.restart", "replica.replace", "capacity.down")


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def condition(ok, message):
    if not ok:
        raise ValueError(message)


def proof(name, effect):
    before, after = effect["before"], effect["after"]
    if name == "request.hold_and_release":
        condition(before["state"]["phase"] == "inactive" and after["state"]["phase"] == "active"
                  and effect["receipt"]["action"] == "activate", "release missing")
    elif name in ("capacity.up", "capacity.down", "replica.replace"):
        def members(state):
            return {row["actor_id"] for row in state["replicas"] if row["state"] == "RUNNING"}
        old, new = members(before), members(after)
        condition(before["deployed_at"] == after["deployed_at"], "application epoch changed")
        if name == "replica.replace":
            condition(len(old) == len(new) == 2 and old-new == {effect["killed_actor_id"]} and len(new-old)==1,
                      "killed actor did not recover on a fresh replica")
        else:
            first, last = (1, 2) if name == "capacity.up" else (2, 1)
            condition(len(old)==before["ready"]==first and len(new)==after["ready"]==after["target"]==last
                      and effect["receipt"]["result"]["target"]==last, "capacity and Ready actors differ")
    elif name == "kv.reset":
        samples=effect["samples"]
        ids={s[k]["replica_id"] for s in samples for k in ("before","after")}
        hits=[s["after"]["hits"]-s["before"]["hits"] for s in samples]
        queries=[s["after"]["queries"]-s["before"]["queries"] for s in samples]
        condition(len(ids)==1 and len(hits)==3 and all(q>0 and 0<=h<=q for h,q in zip(hits,queries))
                  and hits[0]>=128 and hits[1]<hits[0]/4 and hits[2]>=128
                  and effect["receipt"]["result"]["status"]=="ENGINE_RETURNED","warm/cold/rewarm counters failed")
    else:
        condition(effect["exited"]["job_status"]=="FAILED" and effect["restarted"]["ready"]
                  and effect["exited"]["job_id"]!=effect["restarted"]["job_id"] and before["state"]==after["state"]
                  and effect.get("replayed"),"controller state or deduplication missing")


def hardware(name,effect,nodes):
    before,after=effect["npu_before"],effect["npu_after"]
    for point in (before,after):
        assigned=point["actors"]
        condition(point["node_hosts"]==nodes and len(nodes)==4 and point["total"]==4 and
                  len(assigned)==len(set(assigned.values())) and set(assigned.values())<=set(nodes)
                  and point["available"]==4-len(assigned),"NPU reservation or topology mismatch")
    condition(after["available"]-before["available"]=={"capacity.up":-1,"capacity.down":1}.get(name,0),
              "wrong NPU capacity delta")
    if name=="replica.replace":
        condition(set(before["actors"])-set(after["actors"])=={effect["killed_actor_id"]}
                  and len(set(after["actors"])-set(before["actors"]))==1,"NPU readback lacks the replacement actor")


def audit(root, seal):
    files={name:root/name for name in ("mixed-plan.json","mixed-target.json","mixed.jsonl","mixed-run/traffic/run.json",
           "mixed-run/traffic/programs.jsonl","mixed-run/traffic/requests.jsonl","mixed-run/effects.jsonl")}
    hashes={}
    for name,path in files.items():
        if path.is_file():
            with path.open("rb") as stream:
                hashes[name]=hashlib.file_digest(stream,"sha256").hexdigest()
    missing=sorted(set(files)-set(hashes))
    if missing:
        return dict(status="NOT RUN",missing=missing,hashes=hashes)
    condition(hashes["mixed-plan.json"]==seal,"frozen plan mismatch")
    plan=json.loads(files["mixed-plan.json"].read_text())
    condition(plan["trace"]==hashes["mixed.jsonl"] and tuple(x[1] for x in plan["hooks"])==ACTIONS,"frozen trace or actions changed")
    target=json.loads(files["mixed-target.json"].read_text())
    condition(all(cal["evidence"]["mixed-target.json"]==hashes["mixed-target.json"] for cal in plan["calibration"]),"hardware differs from calibration")
    base=root/"mixed-run"
    metadata=json.loads((base/"traffic/run.json").read_text())
    condition(metadata["trace_sha256"]==plan["trace"] and metadata["business_timeout"]==-1,"traffic config or trace differs")
    effects=rows(base/"effects.jsonl")
    traffic=rows(base/"traffic/requests.jsonl")
    tasks=rows(base/"traffic/programs.jsonl")
    trace=rows(files["mixed.jsonl"])
    ids=[r["program_id"] for r in tasks]
    complete=len(set(ids))==len(ids)==len(trace) and set(ids)=={r["program_id"] for r in trace}
    good=[r for r in traffic if r["outcome"]=="ok" and r["output_tokens"]>0 and r["input_tokens"]>0 and r["output_text"]]
    minutes={math.floor(r["last_token"]/60) for r in good}
    arrivals={math.floor(r["arrival"]/60) for r in traffic}
    evaluated=[]
    for name in ACTIONS:
        records=[e for e in effects if e["operation"]==name]
        row=dict(operation=name,mechanism="FAIL",overlapped_by_successful_traffic=False)
        try:
            condition(len(records)==1,"missing or duplicated action")
            action=records[0]
            condition("effect" in action and "error" not in action,str(action.get("error","missing action readback")))
            start=action["start"]-metadata["started_unix"];end=action["end"]-metadata["started_unix"]
            overlap=[r["request_id"] for r in good if r["arrival"]<=end and r["last_token"]>=start]
            post=[r["request_id"] for r in good if r["arrival"]>=end]
            row.update(overlap_count=len(overlap),first_overlapping_request=next(iter(overlap),None),post_count=len(post))
            row["overlapped_by_successful_traffic"]=bool(overlap and post)
            if name=="mod.restart":
                resets=[e["effect"]["receipt"] for e in effects if e["operation"]=="kv.reset" and "effect" in e]
                state=action["effect"]
                condition(resets==[state["replayed"]] and state["before"]["resource_version"]==state["after"]["resource_version"],
                          "restarted controller did not return the original reset receipt and resource version")
            proof(name,action["effect"])
            hardware(name,action["effect"],target["node_hosts"])
            row["mechanism"]="PASS"
            condition(row["overlapped_by_successful_traffic"],"successful live traffic or subsequent requests missing")
            row["status"]="PASS"
        except (KeyError,TypeError,ValueError,IndexError) as exc:
            row.update(status="FAIL",reason=str(exc))
        evaluated.append(row)
    failures=sum(t["outcome"]!="completed" for t in tasks)
    busy=set(range(60))<=minutes&arrivals
    chronological=tuple(e["operation"] for e in effects)==ACTIONS and all(e["start"]<=e["end"] for e in effects)
    passed=chronological and all(r["status"]=="PASS" for r in evaluated) and complete and not failures and busy and len(effects)==6
    return dict(status="PASS" if passed else "FAIL",arrivals=len(trace),recorded_tasks=len(tasks),complete_denominator=complete,
                failed_tasks=failures,task_outcomes={kind:dict(Counter(t["outcome"] for t in tasks if t["kind"]==kind)) for kind in ("chat","program")},
                request_outcomes=dict(Counter(r["outcome"] for r in traffic)),successful_requests=len(good),successful_minutes=len(minutes&set(range(60))),all_60_minutes_busy=busy,effects=evaluated,hashes=hashes)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study",type=Path)
    parser.add_argument("--manifest-sha256",required=True)
    args=parser.parse_args()
    result=audit(args.study,args.manifest_sha256)
    print(json.dumps(result,indent=2))
    raise SystemExit(0 if result["status"]=="PASS" else 2)
