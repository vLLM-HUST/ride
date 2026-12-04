"""Operate one isolated RIDE model and one Instance Controller between mixed and P6 qualification."""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import sys
import time

from bridge import (ARTIFACT,BASE,HERE,NAME,NATIVE_SOURCE,TOOLS,VARIANT,check,current,get,keep,private,read,release_versions,sha)
from shape import arm_configuration,manager
from variant import idle
from p4_traffic import exercise,access
from p4_accept import audit


def hold(fn,limit=900):
    end=time.monotonic()+limit
    while time.monotonic()<end:
        row=fn()
        if row:return row
        time.sleep(1)
    raise TimeoutError("physical or service observation deadline exceeded")


def execute(active,token,runtime,out,attempt):
    import ray
    from ray import serve
    from ride.sdk import make_action
    from ride.sdk.serve_capacity import ServeCapacity
    from instance_controller.serve_actor import writer_name
    from devices import physical
    sys.path.insert(0,str(TOOLS))
    from model_deployments import discover
    from importlib.util import spec_from_file_location,module_from_spec
    module=spec_from_file_location("p4_candidate_native",NATIVE_SOURCE/"serve_qwen.py")
    src=module_from_spec(module);module.loader.exec_module(src)
    idle(active,token,runtime)
    candidate=read(HERE/"p6-candidate.json")
    check(candidate["sha256"]==sha(HERE/candidate["wheel"]),"candidate wheel drift")
    baseline=read(BASE/"p6-study"/active["run"]/"study/binding.json")
    pod=read(HERE/"npu-pods.json")
    dev=lambda:physical(ray,pod,baseline["npu_devices"])
    initial=dev()
    check(not any(d["processes"] for d in initial),"external device process still alive")
    keep(out/"physical-before.json",initial)
    keep(out/"versions.json",release_versions())
    name="ride-v01-9460-p4-"+attempt
    cfg=arm_configuration(dict(args=src.model_config("NPU",{})),"capacity","mechanism",service=name)
    endpoint="http://127.0.0.1:18671/"+name
    cfg.update(id=name,endpoint=endpoint)
    model=cfg["args"]["llm_configs"][0]
    check(model["log_engine_metrics"] is candidate["log_engine_metrics"] and model["engine_kwargs"]["disable_log_stats"] is candidate["disable_log_stats"],"different telemetry profile")
    # The maximum time Serve may wait on existing streams is a replica lifecycle policy.
    model["deployment_config"]["graceful_shutdown_timeout_s"]=180
    model["deployment_config"]["graceful_shutdown_wait_loop_s"]=1
    keep(out/"model.json",cfg)
    control,state,_=manager(active,token)
    check(all(row["id"]!=name for row in state["model_services"]),"model name already exists; use a new attempt")
    env=dict(model["runtime_env"]["env_vars"],RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",PATH=str(BASE/"venv/bin")+":"+os.environ["PATH"])
    spec=dict(id=name,type="ray-serve-llm",model=NAME,endpoint=endpoint,executor="ray",num_cpus=0,
              configuration=str(out/"model.json"),configuration_sha256=sha(out/"model.json"),resources={"node:__internal_head__":.001},
              runtime_env={"env_vars":env})
    keep(out/"owner.json",dict(private_run=active["run"],workspace=state["workspace"],runtime=runtime,attempt=attempt,
                                model=name,candidate_sha256=VARIANT,source_capsule=HERE.name))
    serve.start(proxy_location="HeadOnly",http_options=dict(host="127.0.0.1",port=18671,request_timeout_s=-1))
    model_job=control.models.start(name,spec,expected_job_id=None,operation_id=name+"-start")["job_id"]
    keep(out/"model-job.json",dict(job=model_job,service=name))
    mod_job=None
    writer=name+"-writer"
    def wait_ready(api,id,job):
        r=api.describe(id)
        check(r["job_id"]==job and r["job_status"] not in ("STOPPED","SUCCEEDED","FAILED"),"job exited or owner changed")
        return r if r["ready"] else None
    try:
        hold(lambda:wait_ready(control.models,name,model_job))
        raw=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
        job=get(active["dashboard"]+"/api/jobs/"+model_job,token)
        app=name+"-"+job["job_id"]
        check(set(raw)=={app} and raw[app]["route_prefix"]=="/"+name,"model application differs from owner")
        dep=discover(active["dashboard"],token,app,endpoint,[NAME])[NAME]
        cap=ServeCapacity(active["dashboard"],app,dep,token=token)
        def point(i,n):
            def at():
                result=cap.observe()
                if not (result["ready"]==result["target"]==len(result["replicas"])==n and ray.available_resources().get("NPU",0)==4-n):
                    return None
                devices=dev()
                if {r["node"] for r in devices if r["processes"]}!={r["node_id"] for r in result["replicas"]}:return None
                return dict(observed=time.time(),serve=result,devices=devices,available_npu=ray.available_resources().get("NPU",0))
            sample=hold(at)
            keep(out/f"point-{i}.json",sample)
            return sample["serve"]
        point(0,1)
        key=out/"instance.token"
        with key.open("x") as f:f.write(secrets.token_hex(32))
        cname=name+"-instance"
        inst=dict(schema="ride.controller/v1",id=cname,role="serve-instance",endpoint=active["dashboard"],application=app,
                  deployment=dep,maximum=4,request_level_drain=True,writer=writer,token_file=str(key),state_file=str(out/"instance.db"))
        config=out/"instance.json";keep(config,inst)
        spec=dict(id=cname,type="instance-serve-scaling",endpoint=active["dashboard"],configuration=str(config),
                  configuration_sha256=sha(config),executor="ray",num_cpus=0,resources={"node:__internal_head__":.001})
        mod_job=control.controllers.start(cname,spec,expected_job_id=None,operation_id=cname+"-start")["job_id"]
        keep(out/"instance-job.json",dict(job=mod_job,id=cname,configuration_sha256=sha(config)))
        hold(lambda:wait_ready(control.controllers,cname,mod_job))
        actor=ray.get_actor(writer_name(app,dep),namespace="ride-instance-mods")
        def scale(n):
            state=ray.get(actor.observe.remote())
            check(state["owner_id"]==cname and state["owner_uid"]==sha(config),"different Instance Actor")
            action=make_action(state,"set_capacity",dict(target=n),operation_id=name+"-scale-"+str(n),actor_id=writer)
            begin=time.time();receipt=ray.get(actor.apply.remote(action,key.read_text()));ack=time.time()
            record=dict(sent=begin,acknowledged=ack,action=action,receipt=receipt)
            keep(out/f"action-{n}.json",record)
            return record
        scale(2);point(1,2)
        scale(4);four=point(2,4)
        def drain():
            # Retain transitional Serve states, including any native STOPPING replicas.
            changes=[]
            deadline=time.monotonic()+300
            while time.monotonic()<deadline:
                snap=cap.observe()
                current=(snap["target"],sorted((r["replica_id"],r["state"]) for r in snap["replicas"]))
                if not changes or current!=changes[-1]["key"]:
                    changes.append(dict(t=time.time(),key=current,serve=snap))
                if snap["target"]==snap["ready"]==len(snap["replicas"])==1:break
                time.sleep(.35)
            keep(out/"drain-states.json",changes)
            return point(3,1)
        workload=exercise(endpoint,NAME,attempt,lambda:scale(1),drain)
        keep(out/"workload.json",workload)
        keep(out/"replica-access.json",access(ray,four,workload["requests"]))
    finally:
        if mod_job:
            check(control.controllers.describe(cname)["job_id"]==mod_job,"refuse foreign controller cleanup")
            control.controllers.stop(cname,expected_job_id=mod_job)
            hold(lambda:control.controllers.describe(cname)["job_status"] in ("STOPPED","SUCCEEDED","FAILED"),180)
        check(control.models.describe(name)["job_id"]==model_job,"refuse foreign model cleanup")
        control.models.stop(name,expected_job_id=model_job)
        def release():
            if get(active["dashboard"]+"/api/serve/applications/",token)["applications"] or ray.available_resources().get("NPU",0)!=4:return None
            devices=dev()
            return devices if not any(r["processes"] for r in devices) else None
        keep(out/"physical-after.json",hold(release,300))
        (out/"instance.token").unlink(missing_ok=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["submit","run","handoff","status","export"])
    for option in ("expected-run","expected-runtime","attempt"):p.add_argument("--"+option,required=True)
    args=p.parse_args();check(VARIANT and re.fullmatch("[a-z][a-z0-9-]{0,19}",args.attempt),"scoped candidate and attempt required")
    active,token=current(args.expected_run)
    _,state,_=manager(active,token)
    check(state["run_id"]==args.expected_runtime,"wrong management generation")
    home=private(ARTIFACT/active["run"])
    out=private(home/("p4-"+args.attempt))
    facts=dict(run=active["run"],runtime=args.expected_runtime,variant=VARIANT,attempt=args.attempt)
    marker=out/"handoff.json"
    if args.action=="handoff":
        check(not (home/"retirement-intent.json").exists(),"candidate retired")
        idle(active,token,args.expected_runtime)
        keep(marker,facts);return
    if args.action=="run":
        while not marker.exists():time.sleep(5)
        check(read(marker)==facts,"different P4 handoff")
        execute(active,token,args.expected_runtime,out,args.attempt)
        result=audit(out)
        keep(out/"audit.json",result)
        idle(active,token,args.expected_runtime)
        keep(home/"handoff.json",{k:v for k,v in facts.items() if k!="attempt"})
        return
    if args.action=="export":
        approved={"physical-before.json","physical-after.json","model.json","model-job.json","owner.json","instance-job.json",
                  "workload.json","replica-access.json","versions.json","audit.json","drain-states.json",*(f"point-{n}.json" for n in range(4)),
                  *(f"action-{n}.json" for n in (1,2,4))}
        print(json.dumps({name:read(out/name) for name in sorted(approved) if (out/name).is_file() and not (out/name).is_symlink()}));return
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    name="ride-p4-"+active["run"].split("-")[-1]+"-"+args.attempt
    argv=[sys.executable,"-u",str(HERE/"p4.py"),"run","--expected-run",active["run"],"--expected-runtime",args.expected_runtime,"--attempt",args.attempt]
    actual=[j for j in jobs.list_jobs() if j.submission_id==name]
    if args.action=="submit":
        if actual:check(actual[0].entrypoint==shlex.join(argv),"another capsule owns this attempt")
        else:jobs.submit_job(submission_id=name,entrypoint=shlex.join(argv),entrypoint_num_cpus=0,
                            entrypoint_resources={"node:__internal_head__":.001})
    j=jobs.get_job_info(name)
    print(json.dumps(dict(job=name,status=j.status.value,capsule=Path(shlex.split(j.entrypoint)[2]).parent.name,
                          handoff=marker.exists(),ready_points=[n for n in range(4) if (out/f"point-{n}.json").exists()],
                          audited=(out/"audit.json").exists(),released=(out/"physical-after.json").exists())))


if __name__=="__main__":
    os.umask(0o077)
    main()
