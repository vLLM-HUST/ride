"""Verify the new Ray-backed Request Mod against live metrics and both traffic paths before freezing."""
import asyncio
import json
import os
from pathlib import Path
import time

from hooks import wait_until
from measure import check,digest,write

WHEEL="a2d95e8a9f7b575c4aa738b0a119646e6569888c3bed4fb996dac13c01b255c2"
MODULE="d63323ef4fc59a909c609b5ab172231687ece76e3502eb343a3e0b5f4c1140c7"


def binding(ready,gcs,application,deployment,model,dashboard):
    fields={"request_overlay","request_wheel_sha256","request_metrics"}
    if not fields.intersection(ready):return None
    check(fields<=ready.keys(),"partial Request metrics binding")
    metrics=dict(type="ray-serve-vllm",gcs=gcs,application=application,deployment=deployment,model=model,dashboard=dashboard)
    check(ready["request_wheel_sha256"]==WHEEL and ready["request_metrics"]==metrics,"wrong Request artifact or telemetry target")
    directory=Path(ready["request_overlay"])
    expected=Path("/workspace/home/ride-production-260/control/request-overlays")/WHEEL
    check(directory==expected and directory.resolve()==expected and
          digest(directory/"thunderagent_controller_mod/ride_managed/ray_metrics.py")==MODULE,"Request overlay differs from stage")
    # Ray's authenticated workers inherit the private token; do not serialize it in a spec or journal.
    search=[str(directory)]+[p for p in os.environ.get("PYTHONPATH","").split(os.pathsep) if p and p!=str(directory)]
    return metrics,dict(env_vars={"PYTHONPATH":os.pathsep.join(search)})


def valid_observation(status,name,target):
    item=status.get("engine_metrics",{}).get(name,{})
    sample=item.get("last_observation") or {}
    if not item.get("healthy") or item.get("error") or not sample:return None
    check(item["source"]=="ray-serve-vllm" and all(sample[k]==target[k] for k in ("application","deployment","model")),
          "Request Mod observed a different target")
    rows=sample["replicas"]
    check(rows and len({r["replica_id"] for r in rows})==len(rows) and all(r["worker_id"] and r["node_id"] for r in rows)
          and sample["kv_capacity_tokens"]>0 and 0<=sample["kv_usage_fraction"]<=1
          and min(sample["running_requests"],sample["waiting_requests"])>=0,"incomplete engine samples")
    return sample if 0<=time.time()-sample["sampled_at"]<=30 else None


async def completions(url,model,pid,work):
    import httpx
    results={}
    async with httpx.AsyncClient(timeout=None,trust_env=False) as http:
        for kind in ("chat","program"):
            args={"program_id":pid,"is_last_step":True} if kind=="program" else {}
            req_id=pid+"-"+kind
            async with http.stream("POST",url+"/v1/chat/completions",headers={"X-Request-ID":req_id},
                    json=dict(model=model,messages=[{"role":"user","content":"Name a planet."}],temperature=0,
                              stream=True,stream_options={"include_usage":True},max_tokens=12,**args)) as res:
                res.raise_for_status()
                text=[];usage=None;done=False
                async for line in res.aiter_lines():
                    if not line.startswith("data:"):continue
                    data=line[5:].strip()
                    if data=="[DONE]":done=True;break
                    frame=json.loads(data)
                    check(frame.get("model")==model,"response model mismatch")
                    if frame.get("usage"):usage=frame["usage"]
                    for choice in frame.get("choices",[]):
                        part=choice.get("delta",{}).get("content")
                        if part:text.append(part)
                check(done and text and usage and min(usage["prompt_tokens"],usage["completion_tokens"])>0,
                      "incomplete streaming generation")
                results[kind]=dict(request_id=req_id,model=model,text="".join(text),usage=usage)
                write(work/("precheck-"+kind+".json"),results[kind])
        response=await http.post(url+"/programs/release",json={"program_id":pid})
        response.raise_for_status();release=response.json()
        check(release["program_id"]==pid and release["released"] is True,"precheck Program not released")
        return dict(responses=results,release=release)


def qualify(runtime,work,configuration,spec,cfg,metrics):
    from ride.sdk import PeerClient,StateClient,make_action
    name=cfg["operation_prefix"]+"-precheck"
    service=cfg["model_resource"]
    c=dict(configuration,id=name,state_file=str(work/(name+".sqlite")))
    path=work/(name+".json");write(path,c)
    owned=dict(spec,id=name,configuration=str(path),configuration_sha256=digest(path))
    op=name+"-start"
    write(work/"precheck-intent.json",dict(operation_id=op,spec=owned))
    job=runtime.controllers.start(name,owned,expected_job_id=None,operation_id=op)["job_id"]
    write(work/"precheck-job.json",dict(job_id=job,id=name))
    try:
        def live():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==job and row["job_status"] not in ("STOPPED","SUCCEEDED","FAILED"),"precheck Job is not live")
            return row.get("ready")
        wait_until(live,120)
        peer=PeerClient(c["endpoint"],token=Path(c["control_token_file"]).read_text().strip(),timeout=8)
        identity=peer.get("/identity")
        check(identity["id"]==name and identity["configuration_sha256"]==owned["configuration_sha256"]
              and identity["source_sha256"]["ray_metrics.py"]==MODULE,"live Request code or config differs")
        state=StateClient(peer);before=state.observe_instance(service)
        check(before["state"]["phase"]=="inactive","precheck journal is not fresh")
        action=make_action(before,"activate",dict(replica=service,job_id=cfg["model_job"],endpoint=cfg["model_endpoint"]),
                           operation_id=name+"-activate",actor_id=cfg["writer"])
        ack=state.apply(action)
        sample=wait_until(lambda:valid_observation(peer.get("/status"),service,metrics),90)
        write(work/"precheck-health.json",dict(job=job,identity_sha256=identity["source_sha256"],before=before,activate=ack,engine=sample))
        # The whole qualification gate has an operational watchdog. Model requests use timeout=None.
        completed=asyncio.run(asyncio.wait_for(completions(c["endpoint"],metrics["model"],name,work),timeout=180))
        status=peer.get("/status")
        check(status["ordinary_request_routing"]["selected"][service]>=1 and not status["active_programs"],
              "ordinary request did not route, or the Program is still active")
        after=valid_observation(status,service,metrics)
        check(after,"stale engine observation after generation")
        write(work/"precheck-generations.json",dict(job=job,identity=identity["source_sha256"],action=ack,
              real_engine=sample,after=after,**completed))
    except Exception as exc:
        write(work/"precheck-failure.json",dict(job=job,error=type(exc).__name__,detail=str(exc)[:300]))
        raise
    finally:
        runtime.controllers.stop(name,expected_job_id=job)
        def stopped():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==job,"precheck Job replaced")
            return row if row["job_status"] in ("FAILED","STOPPED","SUCCEEDED") else None
        row=wait_until(stopped,120)
        write(work/"precheck-removed.json",{k:row[k] for k in ("id","job_id","job_status")})
        check(row["job_status"]=="STOPPED","precheck Job did not shut down cleanly")
