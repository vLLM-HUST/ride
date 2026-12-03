"""Reconcile immutable trace, client responses, counters and independent Mod readback."""
import hashlib
import json
import math
from pathlib import Path

from verify_v01 import check_completion, check_stream, require

D = Path(__file__).resolve().parent / "runs/v01-four-9455"


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def audit_mod():
    events = rows(D/"g2-r1/effects.jsonl")
    names = [e["event"] for e in events]
    require(names == "ready ready before ready empty_queue proposal observer_write_rejected writer_conflict apply independent_readback completion release duplicate mod_crash completion release terminal terminal terminal".split(), "event order")
    require([e["unix"] for e in events] == sorted(e["unix"] for e in events), "clock order")
    data = [e["data"] for e in events]
    jobs = {data[i]["name"]: data[i]["job"] for i in (0, 1, 3)}
    require(len(set(jobs.values())) == 3, "Job isolation")
    for i in (0,1,3):
        require(data[i]["observed"]["ready"] and data[i]["observed"]["job_id"] == data[i]["job"], "ready identity")
    before, proposal, receipt, after = data[2], data[5], data[8]["receipt"], data[9]
    intent = proposal["intent"]
    digest = hashlib.sha256(json.dumps(intent,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    require(proposal["observed_waiting_requests"] > 0 and data[6]["http"] == 403 and "Conflicting" in data[7], "permissions and waiting")
    require(data[12]["receipt"] == receipt and receipt["request_sha256"] == digest and receipt["operation_id"] == intent["operation_id"], "idempotency and payload")
    require(before["state"]["phase"]=="inactive" and after["state"]["phase"]=="active", "actual state transition")
    require(before["owner_uid"]==receipt["owner_uid"]==after["owner_uid"] and before["resource_version"]==receipt["before_resource_version"]!=after["resource_version"]==receipt["resource_version"],"owner and version")
    require(after["object"]["uid"]==data[0]["job"]==after["state"]["job_id"],"model job binding")
    require(data[13]["job"]==data[3]["job"] and data[13]["status"]=="FAILED","crashed Mod identity")
    require(data[10]["id"]!=data[14]["id"],"distinct completions")
    for i in (10,14):
        check_completion(json.dumps(data[i]),"qwen")
        require(data[i+1]["released"],"release")
    log=(D/"ride-v01-g2-r1.log").read_text()
    for i in (16,17,18):
        require(jobs[data[i]["name"]]==data[i]["job"] and data[i]["status"]==("FAILED" if i==16 else "STOPPED"),"terminal job")
    for i in (0,1):
        require(data[i]["job"] in log,"corroborating Ray Job log")
    return [{"unix":e["unix"],"event":e["event"]} for e in events]


def audit_chat(path):
    observations=read(path)["observations"]
    require([r["http_status"] for r in observations]==[200,200,200,200,200,404],"chat HTTP")
    catalog={m["id"] for m in json.loads(observations[0]["body"])["data"]}
    modes=set()
    for r in observations[1:-1]:
        p=r["payload"]
        (check_stream if p["stream"] else check_completion)(r["body"],p["model"])
        modes.add((p["model"],p["stream"]))
    require(modes=={(m,s) for m in ("qwen-0.5b","qwen-7b") for s in (True,False)} and len(catalog)==2,"model modes")
    require(observations[-1]["payload"]["model"] in observations[-1]["body"],"unknown model")


def metric(samples,name):
    series=[]
    for row in samples:
        vals=[float(item.rsplit(" ",1)[1]) for item in row.get("engine",[]) if item.startswith("vllm:"+name+"{")]
        if len(vals)==1: series.append(vals[0])
    return series


def one_run(host, seed, arm, count, study):
    base=D/("paired-"+host)/arm
    trace=f"trace-{seed}-{count}.jsonl"
    run=read(base/str(count)/"run.json")
    require(hashlib.sha256((D/trace).read_bytes()).hexdigest()==study["trace_hashes"][trace]==run["trace_sha256"], "trace hash")
    programs=rows(base/str(count)/"programs.jsonl")
    requests=rows(base/str(count)/"requests.jsonl")
    expected={p["program_id"]:p["rounds"] for p in rows(D/trace)}
    require(len(programs)==count==len(expected) and {p["program_id"] for p in programs}==set(expected),"arrival ledger")
    require(len(requests)==len({r["request_id"] for r in requests}), "duplicate request")
    for p in programs:
        actual=[r for r in requests if r["program_id"]==p["program_id"] and r["outcome"]=="ok"]
        require(len(actual)==p["rounds_done"] and p["rounds_expected"]==expected[p["program_id"]],"turn ledger")
    ok=[r for r in requests if r["outcome"]=="ok"]
    require(all(r["input_tokens"]>0 and r["output_tokens"]>0 for r in ok),"actual usage")
    ttft=sorted(r["first_token"]-r["arrival"] for r in ok)
    good=sum(p["outcome"]=="completed" and p["terminal_at"]-p["arrived_at"]<=run["deadline"] for p in programs)
    samples=rows(base/f"{count}-metrics.jsonl")
    def delta(name):
        values=metric(samples,name)
        return values[-1]-values[0] if len(values)>1 else None
    return dict(host=host,seed=seed,arm=arm,count=count,completed=sum(p["outcome"]=="completed" for p in programs),turns=len(requests),failed_turns=len(requests)-len(ok),on_time=good,goodput=good/(run["arrival_seconds"]+run["drain_seconds"]),makespan=max(p["terminal_at"] for p in programs),ttft_p95=ttft[math.ceil(.95*len(ttft))-1] if ttft else None,input_tokens=sum(r["input_tokens"] for r in ok),output_tokens=sum(r["output_tokens"] for r in ok),peak_paused=max((r["health"]["paused_count"] for r in samples if "paused_count" in r.get("health",{})),default=None),peak_kv=max(metric(samples,"kv_cache_usage_perc"),default=None),cache_hits=delta("prefix_cache_hits_total"),cache_queries=delta("prefix_cache_queries_total"),preemptions=delta("num_preemptions_total"),records=str((base/str(count)).relative_to(D))+"/")


def audit_cancellation():
    probes=rows(D/"cancel-check01/effects.jsonl")
    require([p["request_id"] for p in probes]==["ride-v01-diag-full-before","ride-v01-diag-close","ride-v01-diag-full-after"],"cancellation controls")
    require("ride-v01-diag-close disconnected, cancelling request" in (D/"ride-v01-cancel-check01.log").read_text(),"Ray proxy disconnect")
    results=[]
    for p in probes:
        def value(snapshot, prefix):
            matches=[v for k,v in snapshot.items() if k.startswith(prefix)]
            require(len(matches)==1,"unambiguous engine counter")
            return matches[0]
        initial=value(p["before"],"vllm:generation_tokens_total{")
        deltas=[value(sample,"vllm:generation_tokens_total{")-initial for sample in p["after"]]
        require(all(value(sample,"vllm:num_requests_running{")==0 for sample in p["after"][-3:]),"engine idle")
        if p["close"]:
            require(0<deltas[-1]<p["budget"] and len(set(deltas[-3:]))==1,"early cessation")
            require(p["events"][-1]!="data: [DONE]","closed before completion")
        else:
            require(deltas[-1]==p["budget"]==128 and p["events"][-1]=="data: [DONE]","positive control")
        results.append({"request_id":p["request_id"],"budget":p["budget"],"generated":deltas[-1],"elapsed":p["elapsed"]})
    return results


def audit():
    audit_chat(D/"dual-r9/chat.json")
    study=read(D/"study-frozen.json")
    measurements=[]
    cancel={}
    for host,seed,order in zip(study["hardware"],study["seeds"],study["order"]):
        status=read(D/f"ride-v01-paired-{host}-status.json")
        require(status["status"]=="SUCCEEDED","outer Job terminal")
        for arm in order:
            for count in (4,12):
                measurements.append(one_run(host,seed,arm,count,study))
        item=read(D/f"paired-{host}/cancel.json")
        require(item["request_id"] in item["first_event"],"cancel identity")
        cancel[host]=[item["abort_before"],item["abort_after"]]
    return dict(cancel_control=audit_cancellation(),mod_timeline=audit_mod(),batches=measurements,cancel_backend_abort=cancel)


if __name__=="__main__":
    result=audit()
    (D/"audit.json").write_text(json.dumps(result,indent=2)+"\n")
    for count in (4,12):
        for arm in ("native","ray-default","model","controller"):
            sel=[b for b in result["batches"] if b["count"]==count and b["arm"]==arm]
            print(count,arm,[(b["completed"],round(b["makespan"],2),round(b["ttft_p95"],2),b["cache_hits"],b["peak_kv"]) for b in sel])
    print("Backend abort counters",result["cancel_backend_abort"])
