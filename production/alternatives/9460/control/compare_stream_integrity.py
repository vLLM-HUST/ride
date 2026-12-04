"""Compare complete, identically scheduled mixed traces without inferring policy speedup."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


def read_rows(path):
    return [json.loads(s) for s in path.read_text().splitlines()]


def index(rows,key):
    table={row[key]:row for row in rows}
    if len(table)!=len(rows):raise ValueError("non-unique trace identifiers")
    return table


def load(folder):
    manifest=json.loads((folder/"manifest.json").read_bytes())
    files=["mixed.jsonl","mixed-plan.json","mixed-run/traffic/programs.jsonl","mixed-run/traffic/requests.jsonl"]
    for name in files:
        if hashlib.sha256((folder/name).read_bytes()).hexdigest()!=manifest["sha256"][name]:
            raise ValueError("source digest differs: "+name)
    trace=index(read_rows(folder/files[0]),"program_id")
    programs=index(read_rows(folder/files[2]),"program_id")
    requests=index(read_rows(folder/files[3]),"request_id")
    if programs.keys()!=trace.keys():raise ValueError("incomplete task accounting")
    return manifest,trace,programs,requests


def classify(program):
    if program["outcome"]=="completed":return "completed"
    cause=program.get("error") or ""
    if "409 Conflict" in cause:return "HTTP 409"
    if "500 Internal Server Error" in cause:return "HTTP 500"
    if "Missing output, usage or stream terminator" in cause:return "incomplete stream"
    return program["outcome"]


def describe(program, requests):
    rows=[requests[key] for key in [program["program_id"]+"-"+str(i) for i in range(program["rounds_expected"])] if key in requests]
    details=[]
    for row in rows:
        details.append({**{k:row.get(k) for k in ("request_id","http_status","response_request_id","response_id","outcome",
                                                      "output_tokens","saw_done","saw_usage","finish_reason")},
                        "ttft_ms":1000*(row["first_token"]-row["arrival"]) if row["first_token"] is not None else None})
    return dict(result=classify(program),rounds=details)


def compare(older,newer):
    m0,t0,p0,r0=load(older)
    m1,t1,p1,r1=load(newer)
    if t0!=t1 or m0["run"]!=m1["run"] or m0["model_job"]==m1["model_job"]:
        raise ValueError("requires identical input trace, the same cluster generation and two distinct model jobs")
    matrix=Counter()
    exceptions=[]
    for pid in t0:
        a,b=classify(p0[pid]),classify(p1[pid])
        matrix[a,b]+=1
        if (a,b)!=("completed","completed"):
            exceptions.append(dict(program=pid,kind=p0[pid]["kind"],older=describe(p0[pid],r0),newer=describe(p1[pid],r1)))
    return dict(hardware_generation=m0["run"],jobs=[m0["model_job"],m1["model_job"]],
                input_trace_sha=m0["sha256"]["mixed.jsonl"],arrivals=len(t0),requests=[len(r0),len(r1)],
                outcomes=[dict(older=a,newer=b,count=n) for (a,b),n in sorted(matrix.items())],
                exceptions=exceptions)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("older",type=Path)
    p.add_argument("newer",type=Path)
    args=p.parse_args()
    print(json.dumps(compare(args.older,args.newer),indent=2))
