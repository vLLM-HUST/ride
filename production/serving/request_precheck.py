"""Verify the new Ray-backed Request Mod against live metrics and both traffic paths before freezing."""
import asyncio
import json
import os
from pathlib import Path
import time

from hooks import wait_until
from measure import check,digest,write
from stream_precheck import HANDOFF_MODULE,HANDOFF_WHEEL,TRACE_WHEEL,STREAM_CANDIDATES

WHEEL="a2d95e8a9f7b575c4aa738b0a119646e6569888c3bed4fb996dac13c01b255c2"
MODULE="d63323ef4fc59a909c609b5ab172231687ece76e3502eb343a3e0b5f4c1140c7"


GEOMETRY_WHEEL="e34165e3f5a485ad45896c103c690ed8ef7195d773ca1c1759d28068aa1a5400"
GEOMETRY_MODULE="f7f526a3169b6f8dcc5dc319d2b79867cc525ceebeb4c01ebb50b66fd9bc9866"
GEOMETRY_SERVER="de391aa07046866fc0931ad52f3db78dd07a052b8493df0716c2f5a02119b5af"
GEOMETRY_SOURCE="5c97cdb4ecc0ec570ff662a414d114217aa61f8071b2c9d8094ea1e637649893"


SAMPLER_WHEEL="f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"
SAMPLER_MODULE="4d89072e442218839e64dc648858530bdde84422d4a6dd1186f49c8dd2451c13"
SAMPLER_SERVER="683972161a7e3e9d7a5efc57ad6f65d7aa4e0e2df28bb9d7602173064cfd2f08"


def binding(ready,gcs,application,deployment,model,dashboard,traffic=None):
    fields={"request_overlay","request_wheel_sha256","request_metrics"}
    if not fields.intersection(ready):return None
    check(fields<=ready.keys(),"partial Request metrics binding")
    metrics=dict(type="ray-serve-vllm",gcs=gcs,application=application,deployment=deployment,model=model,dashboard=dashboard)
    pin=ready["request_wheel_sha256"]
    hashes={"ray_metrics.py":MODULE}
    if pin in (GEOMETRY_WHEEL,SAMPLER_WHEEL,*STREAM_CANDIDATES):
        check(traffic and traffic.get("server_cls")=="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer",
              "missing model-side engine geometry exporter")
        folder=Path(traffic["runtime_env"]["env_vars"]["RIDE_KV_GEOMETRY_DIR"])
        parent=Path("/workspace/home/ride-production-260/control-state")/ready["private_run"]
        check(folder.is_absolute() and folder.resolve()==folder and folder.is_dir() and folder.name=="engine-geometry"
              and folder.parent.parent.parent==parent and not folder.stat().st_mode&0o077 and folder.stat().st_uid==os.getuid(),
              "wrong private model geometry directory")
        metrics["geometry_dir"]=str(folder)
        hashes={"ray_metrics.py":GEOMETRY_MODULE,"geometry_server.py":GEOMETRY_SERVER,"geometry.py":GEOMETRY_SOURCE}
    if pin in (SAMPLER_WHEEL,*STREAM_CANDIDATES):
        check(traffic.get("log_engine_metrics") is False and traffic.get("engine_kwargs",{}).get("disable_log_stats") is False,
              "native engine registry must record statistics for the sampler")
        metrics["engine_sampler"]="replica-registry"
        hashes.update({"ray_metrics.py":HANDOFF_MODULE if pin in (HANDOFF_WHEEL,TRACE_WHEEL) else SAMPLER_MODULE,"geometry_server.py":SAMPLER_SERVER})
    check(pin in (WHEEL,GEOMETRY_WHEEL,SAMPLER_WHEEL,*STREAM_CANDIDATES) and ready["request_metrics"]==metrics,"wrong Request artifact or telemetry target")
    directory=Path(ready["request_overlay"])
    expected=Path("/workspace/home/ride-production-260/control/request-overlays")/pin
    check(directory==expected and directory.resolve()==expected and
          all(digest(directory/"thunderagent_controller_mod/ride_managed"/n)==h for n,h in hashes.items()),"Request overlay differs from stage")
    if pin in STREAM_CANDIDATES:
        check(all(digest(directory/"thunderagent_controller_mod"/({"ride_membership.py":"ride_managed/membership.py","upstream.py":"ride_managed/upstream.py",
                          "identity.py":"observability/identity.py"}.get(n,"serving/"+n)))==h
                  for n,h in STREAM_CANDIDATES[pin].items()),
              "wrong stream outcome implementation on the overlay")
    # Ray's authenticated workers inherit the private token; do not serialize it in a spec or journal.
    search=[str(directory)]+[p for p in os.environ.get("PYTHONPATH","").split(os.pathsep) if p and p!=str(directory)]
    return metrics,dict(env_vars={"PYTHONPATH":os.pathsep.join(search)}),hashes["ray_metrics.py"]


def valid_observation(status,name,target):
    item=status.get("engine_metrics",{}).get(name,{})
    sample=item.get("last_observation") or {}
    if not item.get("healthy") or item.get("error") or not sample:return None
    check(item["source"]=="ray-serve-vllm" and all(sample[k]==target[k] for k in ("application","deployment","model")),
          "Request Mod observed a different target")
    if target.get("engine_sampler")=="replica-registry":
        check(sample.get("dynamic_source")=="replica-registry","wrong dynamic source")
    rows=sample["replicas"]
    check(rows and len({r["replica_id"] for r in rows})==len(rows) and all(r["worker_id"] and r["node_id"] for r in rows)
          and sample["kv_capacity_tokens"]>0 and 0<=sample["kv_usage_fraction"]<=1
          and min(sample["running_requests"],sample["waiting_requests"])>=0,"incomplete engine samples")
    return sample if 0<=time.time()-sample["sampled_at"]<=30 else None


async def completions(url,model,pid,work,file_prefix="precheck"):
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
                write(work/(file_prefix+"-"+kind+".json"),results[kind])
        response=await http.post(url+"/programs/release",json={"program_id":pid})
        response.raise_for_status();release=response.json()
        check(release["program_id"]==pid and release["released"] is True,"precheck Program not released")
        return dict(responses=results,release=release)


def qualify(runtime,work,configuration,spec,cfg,metrics,module=MODULE,verify_stream=None):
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
    def live():
        row=runtime.controllers.describe(name)
        check(row["job_id"]==job and row["job_status"] not in ("STOPPED","SUCCEEDED","FAILED"),"precheck Job is not live")
        return row.get("ready")

    def stop_job():
        runtime.controllers.stop(name,expected_job_id=job)
        def stopped():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==job,"precheck Job replaced")
            return row if row["job_status"] in ("FAILED","STOPPED","SUCCEEDED") else None
        row=wait_until(stopped,120)
        check(row["job_status"]=="STOPPED","precheck Job did not shut down cleanly")
        return {k:row[k] for k in ("id","job_id","job_status")}

    with_geometry="geometry_dir" in metrics
    receipt=None
    restart_pending=False
    try:
        for attempt in range(2 if with_geometry else 1):
            prefix="precheck" if attempt==0 else "precheck-restarted"
            if attempt:
                old=job
                write(work/"precheck-earlier-stop.json",stop_job())
                restart_op=name+"-restart"
                write(work/"precheck-restart-intent.json",dict(previous=old,operation_id=restart_op))
                restart_pending=True
                job=runtime.controllers.start(name,owned,expected_job_id=old,operation_id=restart_op)["job_id"]
                check(job!=old,"precheck Job did not change")
                write(work/"precheck-restarted-job.json",dict(job_id=job,previous=old,id=name))
                restart_pending=False
            wait_until(live,120)
            peer=PeerClient(c["endpoint"],token=Path(c["control_token_file"]).read_text().strip(),timeout=8)
            identity=peer.get("/identity")
            check(identity["id"]==name and identity["configuration_sha256"]==owned["configuration_sha256"]
                  and identity["source_sha256"]["ray_metrics.py"]==module,"live Request code or config differs")
            if verify_stream:
                check(all(identity["source_sha256"].get("ride_managed_original.py" if n=="upstream.py" else n)==h for n,h in verify_stream.items()),"stream accounting source differs")
            state=StateClient(peer);before=state.observe_instance(service)
            if not attempt:
                check(before["state"]["phase"]=="inactive","precheck journal is not fresh")
                action=make_action(before,"activate",dict(replica=service,job_id=cfg["model_job"],endpoint=cfg["model_endpoint"]),
                                   operation_id=name+"-activate",actor_id=cfg["writer"])
                receipt=state.apply(action)
            else:
                check(before["state"]["phase"]=="active" and before["state"]["job_id"]==cfg["model_job"]
                      and state.apply(action)==receipt,"same Job membership or deduplication lost on restart")
            if with_geometry:
                from geometry_precheck import surviving_snapshot
                sample,scrape=surviving_snapshot(peer,service,metrics,heartbeat=metrics.get("engine_sampler")=="replica-registry")
                if attempt:
                    previous=json.loads((work/"precheck-gauge.json").read_bytes())["engine_records"]
                    check(previous==scrape["engine_records"],"engine geometry changed during Request Mod restart")
                write(work/(prefix+"-gauge.json"),scrape)
            else:
                sample=wait_until(lambda:valid_observation(peer.get("/status"),service,metrics),90)
            write(work/(prefix+"-health.json"),dict(job=job,identity_sha256=identity["source_sha256"],before=before,activate=receipt,engine=sample))
            # The whole qualification gate has an operational watchdog. Model requests use timeout=None.
            completed=asyncio.run(asyncio.wait_for(completions(c["endpoint"],metrics["model"],name+str(attempt),work,prefix),timeout=180))
            status=peer.get("/status")
            check(status["ordinary_request_routing"]["selected"][service]>=1 and not status["active_programs"],
                  "ordinary request did not route, or the Program is still active")
            after=valid_observation(status,service,metrics)
            check(after,"stale engine observation after generation")
            if verify_stream:
                from stream_precheck import accounting,drain_program
                journal=wait_until(lambda:accounting(peer,c["state_file"],0),20)
                write(work/(prefix+"-accounting.json"),dict(job=job,**journal))
                if attempt:
                    draining=asyncio.run(asyncio.wait_for(drain_program(c,peer,state,cfg,name),180))
                    write(work/"precheck-program-drain.json",dict(job=job,**draining))
            write(work/(prefix+"-generations.json"),dict(job=job,identity=identity["source_sha256"],action=receipt,
                  real_engine=sample,after=after,**completed))
    except Exception as exc:
        write(work/"precheck-failure.json",dict(job=job,error=type(exc).__name__,detail=str(exc)[:300]))
        raise
    finally:
        if restart_pending:
            recovered=runtime.operation(restart_op).get("job_id")
            check(recovered and recovered!=old,"precheck restart not reconciled; keep the intent for scoped removal")
            job=recovered
        write(work/"precheck-removed.json",stop_job())
