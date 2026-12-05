"""Qualify the .7 Request stream ledger using only its own live Ray Serve replica."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import time

from fixture import setup,remove
from hooks import Operator,wait_until
from measure import check,read,write
from replica_handoff import isolated_scope
from stream_precheck import accounting,TRACE_WHEEL


async def success(operator,required_release=False):
    import httpx
    c=operator.cfg
    async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
        call=asyncio.create_task(client.post(c["request_endpoint"]+"/v1/chat/completions",
              headers={"X-Request-ID":c["operation_prefix"]+("-warm" if required_release else "-recovery")},
              json=dict(model=c["traffic_model"],messages=[{"role":"user","content":"What color is grass?"}],temperature=0,max_tokens=12)))
        action=await asyncio.to_thread(operator.release) if required_release else None
        response=await call;response.raise_for_status();row=response.json()
    check(row["model"]==c["traffic_model"] and row["choices"][0]["message"]["content"] and row["usage"]["completion_tokens"]>0,"no real generation")
    return dict(response=row,action=action)


async def interrupt(operator,result,victim,handle):
    import httpx
    c=operator.cfg;rid=c["operation_prefix"]+"-kill-during-stream"
    record=dict(submitted_id=rid,first_bytes=None,returned_id=None,sse_id=None,finished=None,done=False,usage=None,
                frames=0,content_frames=0,remote_error=None,reader_error=None,killed=None)
    async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
        try:
            async with client.stream("POST",c["request_endpoint"]+"/v1/chat/completions",headers={"X-Request-ID":rid},
                  json=dict(model=c["traffic_model"],messages=[{"role":"user","content":"List the numbers from one to five hundred, each on a new line."}],
                            stream=True,stream_options={"include_usage":True},temperature=0,max_tokens=512,ignore_eos=True)) as res:
                record.update(http=res.status_code,returned_id=res.headers.get("x-request-id"))
                res.raise_for_status()
                async for line in res.aiter_lines():
                    if not line.startswith("data:"):continue
                    raw=line[5:].strip()
                    if raw=="[DONE]":
                        record["done"]=True;break
                    frame=json.loads(raw);record["frames"]+=1
                    if frame.get("error"):
                        record["remote_error"]=str(frame["error"])[:800];continue
                    if frame.get("id"):
                        check(record["sse_id"] in (None,frame["id"]),"stream identity changed");record["sse_id"]=frame["id"]
                    if frame.get("usage"):record["usage"]=frame["usage"]
                    for choice in frame.get("choices",[]):
                        if choice.get("finish_reason"):record["finished"]=choice["finish_reason"]
                        if choice.get("delta",{}).get("content"):
                            record["content_frames"]+=1
                            if record["first_bytes"] is None:
                                record["first_bytes"]=time.time()
                                # One real replica, already bound to this exact Actor and deployment epoch.
                                operator.ray.kill(handle,no_restart=True)
                                record["killed"]=dict(actor_id=victim["actor_id"],replica_id=victim["replica_id"],unix=time.time())
        except httpx.HTTPError as e:
            record["reader_error"]=type(e).__name__
    write(result/"interrupted-stream.json",record)
    complete=bool(record["done"] and record["finished"] and record["usage"] and record["usage"].get("completion_tokens",0)>0 and not record["remote_error"])
    check(record["http"]==200 and record["first_bytes"] and record["killed"] and record["content_frames"]>0 and
          record["returned_id"] and record["sse_id"]=="chatcmpl-"+record["returned_id"] and not complete,"failed to produce a correlated interrupted real response")
    return record


def main():
    import ray
    from ray.util.state import get_actor
    p=argparse.ArgumentParser();p.add_argument("action",choices=("start","fault","remove"));p.add_argument("source",type=Path);p.add_argument("output",type=Path)
    args=p.parse_args(); root=args.output;ready=read(args.source/"ready.json")
    check(ready["request_wheel_sha256"]==TRACE_WHEEL,"wrong source wheel")
    label=root.name;check(label in {"trace7","trace7r2"},"unknown trace fixture")
    dedicated=root/(args.source.name+"-"+label)
    if args.action=="start":
        scope=isolated_scope(args.source,root,label)
        try:
            setup(scope,root,scope.name,18701)
            op=Operator(read(root/"operator.json"),root)
            action=asyncio.run(success(op,True))
            live=dict(model_job=op.cfg["model_job"],application=op.cfg["application"],request_endpoint=op.cfg["request_endpoint"],
                      controllers={k:{"id":v["id"],"job_id":v["job_id"]} for k,v in op.cfg["controller_jobs"].items()},
                      scope=str(scope),traffic=op.capacity.observe(),small=op.kv_capacity.observe(),warmup=action)
            write(root/"ready.json",live)
        except BaseException:
            if (root/"fixture/scope.json").exists():remove(root)
            raise
        return
    os.environ["RIDE_RUN_DIR"]=str(dedicated)
    if args.action=="remove":
        remove(root)
        for name in ("management.token","kv-writer.token"):(dedicated/name).unlink(missing_ok=True)
        return
    ray.init(address=read(dedicated/"head.json"),ignore_reinit_error=True,logging_level="ERROR")
    op=Operator(read(root/"operator.json"),root);op.assert_binding();old=op.capacity.observe()
    check(old["ready"]==old["target"]==len(old["replicas"])==1,"requires the single owned traffic-model replica")
    victim,=old["replicas"]
    actor=get_actor(victim["actor_id"])
    check(actor and actor.state=="ALIVE" and actor.ray_namespace=="serve" and actor.node_id==victim["node_id"],"incorrect named Serve actor")
    handle=ray.get_actor(actor.name,namespace=actor.ray_namespace)
    check(handle._actor_id.hex()==victim["actor_id"],"actor changed before injection")
    state=read(Path(op.cfg["controller_jobs"]["request"]["spec"]["configuration"]))["state_file"]
    write(root/"fault-before.json",dict(model_job=ready["job"],application=ready["application"],state=old,journal=accounting(op.peer,state,0)))
    record=asyncio.run(interrupt(op,root,victim,handle))
    def settled():
        import sqlite3
        with sqlite3.connect(Path(state).as_uri()+"?mode=ro",uri=True) as db:
            data,=[v for (raw,) in db.execute("select value from metadata") if raw.startswith("{") and "unknown_requests" in (v:=json.loads(raw))]
        live=op.peer.get("/status")
        if live["active_requests"] or data["inflight"]:return None
        journal=dict(sqlite_unknown=data["unknown_requests"],live_unknown=live["unknown_requests"],inflight=live["active_requests"])
        write(root/"ledger-observed.json",journal)
        check(journal["sqlite_unknown"]==journal["live_unknown"]==1,"interrupted response was not conserved as unknown")
        return journal
    # The API and SQLite must both conserve unknown work after the callback.
    write(root/"fault-ledger.json",wait_until(settled,30))
    def live_new():
        obj=op.capacity.observe()
        return obj if obj["deployed_at"]==old["deployed_at"] and obj["ready"]==1 and len(obj["replicas"])==1 and obj["replicas"][0]["actor_id"]!=victim["actor_id"] else None
    replacement=wait_until(live_new,480)
    from request_precheck import valid_observation
    wait_until(lambda:valid_observation(op.peer.get("/status"),op.cfg["model_resource"],ready["request_metrics"]),60)
    write(root/"recovery.json",dict(before=victim,after=replacement,usage=asyncio.run(success(op)),interrupted_id=record["sse_id"]))


if __name__=="__main__":main()
