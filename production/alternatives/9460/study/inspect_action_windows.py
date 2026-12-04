"""Distinguish client requests in flight from observed token-stream overlap with each control action."""
import argparse
import hashlib
import json
from pathlib import Path


def rows(path):
    return [json.loads(v) for v in path.read_text().splitlines()]


def scan(root,seal):
    plan=(root/"mixed-plan.json").read_bytes()
    if hashlib.sha256(plan).hexdigest()!=seal:raise ValueError("unexpected formal plan")
    expected=[item[1] for item in json.loads(plan)["hooks"]]
    base=root/"mixed-run"
    start=json.loads((base/"traffic/run.json").read_bytes())["started_unix"]
    requests=rows(base/"traffic/requests.jsonl")
    actions=rows(base/"effects.jsonl")
    if [a["operation"] for a in actions]!=expected:raise ValueError("incomplete or reordered controls")
    good=[r for r in requests if r["outcome"]=="ok" and r["output_text"] and
          (r["output_tokens"] or 0)>0 and r["first_token"]<=r["last_token"]]
    # A truncated response can deliver real tokens before any final usage count.
    # programs.py timestamps only nonempty content deltas and stores output_text only on success.
    interrupted = [r for r in requests if r["outcome"] != "ok"
                   and isinstance(r.get("first_token"), (int, float))
                   and isinstance(r.get("last_token"), (int, float))
                   and r["first_token"] <= r["last_token"]]
    def key(r):
        if not r:return None
        return dict(program_id=r["program_id"],round=r["round"],client_request=r["request_id"],
                    response_sse_id=r.get("response_id"),first_token=r["first_token"],last_token=r["last_token"])
    out=[]
    for action in actions:
        lo,hi=action["start"]-start,action["end"]-start
        inflight=[r for r in good if r["arrival"]<=hi and r["last_token"]>=lo]
        streaming=[r for r in inflight if r["first_token"]<=hi]
        partials = [key(r) for r in interrupted if r["first_token"] <= hi and r["last_token"] >= lo]
        before=[r for r in good if r["last_token"]<=lo]
        after=[r for r in good if r["arrival"]>=hi]
        out.append(dict(action=action["operation"],elapsed_start=lo,elapsed_end=hi,application_client_lifetimes=len(inflight),
                        positive_token_streams=len(streaming),interrupted_streams_observed=partials,
                        first_overlap=key(min(streaming,key=lambda r:r["first_token"],default=None)),
                        previous_completed=key(max(before,key=lambda r:r["last_token"],default=None)),
                        first_subsequent=key(min(after,key=lambda r:r["arrival"],default=None))))
    return dict(manifest_sha256=seal,actions=out)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("root",type=Path);p.add_argument("seal")
    a=p.parse_args();print(json.dumps(scan(a.root,a.seal),indent=2))
