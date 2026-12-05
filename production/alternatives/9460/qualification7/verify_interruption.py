"""Independently reconcile the public client, cache/traffic endpoints and dedicated Request journal."""
import argparse
import hashlib
import json
from pathlib import Path


def need(test,reason):
    if not test:raise ValueError(reason)


def verify(folder):
    manifest=json.loads((folder/"manifest.json").read_bytes())
    def row(name):
        rel="trace7r2/"+name+".json";data=(folder/rel).read_bytes()
        need(hashlib.sha256(data).hexdigest()==manifest["sha256"][rel],"export digest mismatch")
        return json.loads(data)
    initial=row("ready");before=row("fault-before");flow=row("interrupted-stream");ledger=row("ledger-observed")
    right=row("recovery");old,=before["state"]["replicas"];new,=right["after"]["replicas"]
    need(before["model_job"]==initial["model_job"]==manifest["model_job"] and before["application"]==initial["application"],"model epoch drift")
    need({*initial["controllers"]}=={"request","instance","kv"} and
         old["actor_id"]==flow["killed"]["actor_id"]==right["before"]["actor_id"] and
         old["replica_id"]==flow["killed"]["replica_id"] and before["state"]["deployed_at"]==right["after"]["deployed_at"],
         "wrong fault victim, epoch or controller set")
    need(flow["http"]==200 and flow["first_bytes"]<=flow["killed"]["unix"] and flow["content_frames"]>0 and
         flow["submitted_id"] and flow["submitted_id"]==flow["returned_id"] and flow["sse_id"]=="chatcmpl-"+flow["returned_id"]==right["interrupted_id"],"missing stream identity or first token")
    complete=bool(flow["finished"] and flow["usage"] and flow["usage"]["completion_tokens"]>0 and flow["done"] and not flow["remote_error"])
    need(not complete,"client observed a complete generation")
    need(before["journal"]==dict(sqlite_unknown=0,live_unknown=0,inflight=0) and
         ledger==row("fault-ledger")==dict(sqlite_unknown=1,live_unknown=1,inflight=0),"incomplete stream missing from public or durable ledger")
    need(new["actor_id"]!=old["actor_id"] and new["state"]=="RUNNING" and
         right["usage"]["response"]["usage"]["completion_tokens"]>0,"replacement did not generate")
    for role,registration in initial["controllers"].items():
        removed=row("fixture/"+role+"-removed");need(removed["job_id"]==registration["job_id"] and removed["job_status"]=="STOPPED","wrong retired controller")
    return dict(model_job=manifest["model_job"],application=initial["application"],controllers=initial["controllers"],
                interrupted=flow["sse_id"],client_outcome="FAILED",request_ledger=ledger,actor_before=old["actor_id"],
                actor_after=new["actor_id"],replacement_output=right["usage"]["response"]["usage"]["completion_tokens"])


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("raw",type=Path);a=p.parse_args()
    print(json.dumps(verify(a.raw),indent=2))
