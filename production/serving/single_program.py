"""Exercise one identifiable queued Program and failure alerts on a dedicated release model."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import runpy
import time

from fixture import remove,setup
from hooks import Operator,wait_until
from measure import check,read,write
from mixed_target import prepare


def observer(operator, snapshot, include_action=True):
    c=operator.cfg
    return snapshot(dict(application=c["application"],workspace=c["workspace"],
        controllers=[r["id"] for r in c["controller_jobs"].values()],model_services=[c["model_resource"]],
        deployments=[c["traffic_deployment"],c["kv_deployment"]],
        management={"endpoint":c["runtime"]},dashboard={"endpoint":c["dashboard"],
        "token_file":os.environ["RIDE_DIAGNOSTIC_DASHBOARD_TOKEN_FILE"]},
        request={"endpoint":c["request_endpoint"],"token_file":c["writer_token_files"]["request"]},
        action_ids=[c["operation_prefix"]+"-activate"] if include_action else [],inspect_program_ids=True,inspect_resources=True))


def counts(row):
    return {k:row[k] for k in ("active_requests","waiting_requests","active_programs","unknown_requests")}


async def generate(client,c,program,first):
    payload=dict(model=c["traffic_model"],program_id=program,is_last_step=False,temperature=0,max_tokens=64,
                 stream=True,stream_options={"include_usage":True},messages=[{"role":"user","content":"Name one planet in our Solar System."}])
    submitted=time.time();rid=program+"-round-0";returned=None;sid=None;done=False;usage=None;finish=None;pieces=[]
    async with client.stream("POST",c["request_endpoint"]+"/v1/chat/completions",headers={"X-Request-ID":rid},json=payload) as response:
        response.raise_for_status()
        returned=response.headers.get("x-request-id")
        async for line in response.aiter_lines():
            if not line.startswith("data:"):continue
            data=line[5:].strip()
            if data=="[DONE]":
                done=True;break
            frame=json.loads(data)
            check(frame.get("model")==c["traffic_model"],"wrong model")
            if frame.get("id"):
                if sid is None:sid=frame["id"]
                check(sid==frame["id"],"stream ID changed")
            if frame.get("usage"):usage=frame["usage"]
            for choice in frame["choices"]:
                if choice.get("finish_reason"):finish=choice["finish_reason"]
                text=choice.get("delta",{}).get("content")
                if text:
                    if not first:first.append(time.time())
                    pieces.append(text)
    check(done and pieces and finish and returned and sid=="chatcmpl-"+returned and usage and
          min(usage["prompt_tokens"],usage["completion_tokens"])>0,"no complete correlated real response")
    return dict(program_id=program,client_request_id=rid,response_request_id=returned,sse_id=sid,
                submitted_unix=submitted,first_token_unix=first[0],completed_unix=time.time(),
                text="".join(pieces),finish_reason=finish,usage=usage,done=done)


async def named(operator,snapshot,folder):
    import httpx
    c=operator.cfg; model=c["model_resource"]; pid=c["operation_prefix"]+"-sole-program"
    initial=operator.peer.get("/status")
    check(counts(initial)==dict(active_requests=0,waiting_requests=0,active_programs=0,unknown_requests=0)
          and initial["members"][model]["phase"]=="inactive" and operator.peer.get("/programs")=={},"initial state is not exclusive")
    write(folder/"initial.json",dict(unix=time.time(),counts=counts(initial),phase="inactive",program_id=pid))
    async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
        first=[]; task=asyncio.create_task(generate(client,c,pid,first))
        try:
            def waiting():
                row=operator.peer.get("/status")
                return row if row["waiting_requests"]==1 else None
            seen=await asyncio.to_thread(wait_until,waiting,30)
            check(not task.done() and not first and counts(seen)==dict(active_requests=0,waiting_requests=1,active_programs=0,unknown_requests=0)
                  and seen["members"][model]["phase"]=="inactive","sole Program was not queued exclusively")
            from replica_handoff import engine_snapshot
            queued_at=time.time()
            nodes={n["NodeID"]:(n["NodeManagerAddress"],n["MetricsExportPort"]) for n in operator.ray.nodes() if n["Alive"]}
            deadline=time.monotonic()+35
            while True:
                engine=await engine_snapshot(client,c,nodes)
                fresh=(engine["target"]==len(engine["workers"])==1 and
                       engine["workers"][0]["values"].get("ray_ride_vllm_sampled_at_seconds",0)>=queued_at)
                if fresh:break
                check(time.monotonic()<deadline,"no fresh engine sample while sole request waited")
                await asyncio.sleep(.5)
            values=engine["workers"][0]["values"]
            check(not task.done() and not first and values["ray_ride_vllm_num_requests_running"]==
                  values["ray_ride_vllm_num_requests_waiting"]==0,"request reached the engine before activation")
            write(folder/"queued.json",dict(unix=queued_at,observed_unix=time.time(),program_id=pid,counts=counts(seen),
                                            received_content=False,engine=engine))
            effect=await asyncio.to_thread(operator.release)
            write(folder/"activate.json",effect)
            result=await task
            check(result["first_token_unix"]>=effect["receipt"]["recorded_at"],"token before action commit")
            write(folder/"generation.json",result)
            observed=observer(operator,snapshot)
            ids=[p["program_id"] for p in observed["program_objects"]]
            check(ids==[pid] and observed["request_actions"][0]["operation_id"]==effect["receipt"]["operation_id"] and
                  len(observed["resources"])>=2 and not observed["alerts"],"missing Program/Mod/deployment/resource/action readback")
            write(folder/"program-inspector.json",observed)
            release=await client.post(c["request_endpoint"]+"/programs/release",json={"program_id":pid})
            release.raise_for_status();ack=release.json()
            check(ack.get("released") is True and ack["program_id"]==pid and operator.peer.get("/programs")=={},"exact Program not released")
            final=counts(operator.peer.get("/status"));check(not any(final.values()),"unfinished state after release")
            write(folder/"released.json",dict(unix=time.time(),receipt=ack,counts=final))
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)


def alerts(operator,snapshot,folder):
    c=operator.cfg
    def capture_failed(crash):
        sample=observer(operator,snapshot)
        wanted=c["controller_jobs"]["kv"]["id"]
        check(any(j["id"]==wanted and j["job_id"]==crash["job_id"] and j["job_status"]=="FAILED" for j in sample["jobs"])
              and {"alert":"job_unready","resource":wanted} in sample["alerts"],"failed KV Mod did not raise a precise alert")
        write(folder/"failed-kv-inspector.json",sample)
    write(folder/"kv-reset.json",operator.reset())
    write(folder/"kv-restart.json",operator.restart(observe_failure=capture_failed))
    clear=observer(operator,snapshot)
    check(not clear["alerts"],"KV alert remained active after recovery")
    write(folder/"restored-kv-inspector.json",clear)
    grant=c["controller_jobs"]["request"]; name=grant["id"];old=grant["job_id"]
    operator.control.controllers.stop(name,expected_job_id=old)
    def unavailable():
        sample=observer(operator,snapshot)
        names={(a["alert"],a["resource"]) for a in sample["alerts"]}
        return sample if ("telemetry_unavailable","programs") in names and ("job_unready",name) in names else None
    down=wait_until(unavailable,60)
    check(any(j["id"]==name and j.get("job_id")==old for j in down["jobs"]),"wrong unavailable controller")
    write(folder/"unavailable-request-inspector.json",down)
    seed=c["operation_prefix"]+"-diagnostic-restart-request"
    state=Path(grant["spec"]["configuration"]).parent
    write(state/"request-restart-intent.json",dict(operation_id=seed,previous=old))
    new=operator.control.controllers.start(name,grant["spec"],expected_job_id=old,operation_id=seed)["job_id"]
    check(new!=old,"no replacement Request Job")
    write(state/"request-restarted-job.json",dict(previous=old,job_id=new))
    def restored():
        sample=observer(operator,snapshot)
        return sample if not sample["alerts"] and any(r["job_id"]==new and r["ready"] for r in sample["jobs"]) else None
    write(folder/"restored-request-inspector.json",wait_until(restored,120))


def main():
    import ray
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path);parser.add_argument("scope",type=Path);parser.add_argument("inspector",type=Path)
    args=parser.parse_args();root=args.output;scope=args.scope
    root.mkdir(mode=0o700,exist_ok=False)
    ready=read(scope/"ready.json")
    check(ready["request_wheel_sha256"]=="a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0" and ready["run"]==scope.name,
          "requires the exact isolated .6 model")
    gcs=read(scope/"head.json");ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
    prepare(ray,scope,root,ready,read(scope/"models.json"),gcs,create=True)
    snapshot=runpy.run_path(str(args.inspector))["snapshot"]
    try:
        setup(scope,root,scope.name,18701)
        operator=Operator(read(root/"operator.json"),root)
        operator.assert_binding()
        asyncio.run(named(operator,snapshot,root))
        alerts(operator,snapshot,root)
    finally:
        if (root/"fixture/scope.json").is_file():remove(root)
    print(json.dumps(dict(model_job=ready["job"],application=ready["application"],study=scope.name,output=str(root))))


if __name__=="__main__":main()
