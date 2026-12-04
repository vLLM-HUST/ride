"""Audit the observed client request → returned HTTP ID → SSE ID on the formal trace."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


def audit(study, seal):
    def content(name):
        return (study/name).read_bytes()
    def lines(name):
        return [json.loads(i) for i in content(name).splitlines()]
    def sha(value):
        return hashlib.sha256(value).hexdigest()
    plan=content("mixed-plan.json")
    if sha(plan)!=seal or json.loads(plan)["trace"]!=sha(content("mixed.jsonl")):
        raise ValueError("frozen trace and plan must match")
    full=lines("mixed-run/traffic/requests.jsonl")
    programs={r["program_id"]:r for r in lines("mixed-run/traffic/programs.jsonl")}
    required={"http_status","response_request_id","response_id","response_id_changed","saw_done","saw_usage","finish_reason"}
    if any(not required<=r.keys() for r in full):
        return dict(status="UNSUPPORTED",reason="client did not record HTTP and SSE fields",request_records=len(full))
    ids=Counter();client=Counter();response=Counter();reasons=Counter();status=Counter()
    bad=[];mismatch=[];unmapped_streams=[];fully_mapped=0;verified=0
    for r in full:
        req,returned,stream=r["request_id"],r["response_request_id"],r["response_id"]
        client[req]+=1
        if returned:response[returned]+=1
        if stream:ids[stream]+=1
        mapped=bool(returned and stream=="chatcmpl-"+returned and not r["response_id_changed"])
        if (stream is not None or r.get("first_token") is not None) and not mapped:
            unmapped_streams.append(req)
        fully_mapped+=mapped
        status[str(r["http_status"])]+=1
        reasons[str(r["finish_reason"])]+=1
        completed=(r["http_status"]==200 and mapped and bool(r["finish_reason"]) and r["saw_done"] and
                   r["saw_usage"] and (r["input_tokens"] or 0)>0 and (r["output_tokens"] or 0)>0 and bool(r["output_text"]))
        if completed:verified+=1
        if r["outcome"]=="ok" and not completed:mismatch.append(req)
        if r["outcome"]!="ok":
            task=programs.get(r["program_id"],{})
            bad.append({k:r[k] for k in ("request_id","program_id","round","arrival","first_token","last_token","http_status",
                       "response_request_id","response_id","response_id_changed","finish_reason","saw_done","saw_usage","outcome")}
                       |dict(task_error=task.get("error"),mapped=mapped))
    duplicate={k:sum(v>1 for v in counts.values()) for k,counts in (("client",client),("HTTP",response),("SSE",ids))}
    return dict(status="PASS" if not mismatch and not unmapped_streams and not any(duplicate.values()) else "FAIL",request_records=len(full),
                http_status=dict(status),finish_reasons=dict(reasons),mapped_http_sse=fully_mapped,
                fully_verified_generations=verified,duplicate_ids=duplicate,unverifiable_reported_successes=mismatch,
                unmapped_observed_streams=unmapped_streams,incomplete_streams=bad,requests_sha256=sha(content("mixed-run/traffic/requests.jsonl")),manifest_sha256=seal)


if __name__=="__main__":
    c=argparse.ArgumentParser(description=__doc__)
    c.add_argument("study",type=Path);c.add_argument("--manifest-sha256",required=True)
    a=c.parse_args();out=audit(a.study,a.manifest_sha256);print(json.dumps(out,indent=2))
    raise SystemExit(0 if out["status"]=="PASS" else 2)
