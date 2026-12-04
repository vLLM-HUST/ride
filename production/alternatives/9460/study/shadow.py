"""Run the frozen native traces on unchanged stock Serve with default and tuned proxy settings."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace

from bridge import ARTIFACT,BASE,CANDIDATE,HERE,MGMT,NAME,STUDY,TOOLS,VARIANT,check,current,get,keep,object_hash,private,read,sha
from proxy_mode import attest,attest_server,configure
from shape import manager
from supervisor import write_atomic
from variant import idle


def stock_config(reference,service):
    import copy
    cfg=copy.deepcopy(reference)
    model,=cfg["args"]["llm_configs"]
    observed=model.pop("server_cls")
    check(observed=="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer","unexpected original observation class")
    policy=read(CANDIDATE)
    check(model["log_engine_metrics"] is policy["log_engine_metrics"] and model["engine_kwargs"]["disable_log_stats"] is policy["disable_log_stats"],"native telemetry settings differ")
    for runtime in (model["runtime_env"],cfg["args"]["ingress_deployment_config"]["ray_actor_options"]["runtime_env"]):
        variables=runtime["env_vars"]
        variables.pop("RIDE_KV_GEOMETRY_DIR",None)
        variables["PYTHONPATH"]=os.pathsep.join(x for x in variables["PYTHONPATH"].split(os.pathsep) if x!=str(ARTIFACT/"packages"))
    check(cfg["id"]==service and cfg["endpoint"].endswith("/"+service),"original model route differs")
    return cfg


def wait(fn,seconds):
    end=time.monotonic()+seconds
    while True:
        value=fn()
        if value:return value
        check(time.monotonic()<end,"readback deadline exceeded")
        time.sleep(2)


def run_mode(mode,active,token,runtime,home,original,manifest,common,api,cfg):
    sys.path.insert(0,str(TOOLS))
    import ray
    from ray import serve
    from ride.sdk.serve_capacity import ServeCapacity
    from devices import physical
    from campaign import validate_manifest
    from model_deployments import discover
    from measure import measure
    from audit import batch
    import access_records
    ray.cloudpickle.register_pickle_by_value(access_records)
    calibration=manifest is None
    profile=private(home/(("calibration-stock-proxy-" if calibration else "stock-proxy-")+str(mode)))
    origin=original/("binding.json" if calibration else "frozen.json")
    root=private(profile/"study")
    gen="prod-"+object_hash([active["run"],VARIANT,profile.name,sha(origin)])[:16]
    scope=private(profile/gen)
    check(not (scope/"job.json").exists(),"a stock model Job was already launched under this profile; preserve existing evidence")
    idle(active,token,runtime)
    config=configure(active,token,runtime,mode)
    keep(scope/"proxy-before-model.json",config)
    pods=read(HERE/"npu-pods.json")
    bound=read(original/"binding.json")
    physical_state=lambda:physical(ray,pods,bound["npu_devices"])
    initial=physical_state()
    check(not any(d["processes"] for d in initial),"unexpected allocated device before stock model")
    keep(scope/"physical-before.json",initial);keep(scope/"config.json",cfg)
    model=cfg["args"]["llm_configs"][0]
    service=cfg["id"];endpoint=cfg["endpoint"]
    py=BASE/"venv/bin/python"
    env=dict(model["runtime_env"]["env_vars"],PATH=str(py.parent)+":"+os.environ["PATH"],RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1")
    job="ride-native-"+gen
    entry=shlex.join([str(py),"-u",str(HERE/"native.py"),str(scope/"config.json")])
    api.submit_job(submission_id=job,entrypoint=entry,entrypoint_num_cpus=0,entrypoint_resources={"node:__internal_head__":.001},
                   runtime_env={"env_vars":env})
    keep(scope/"job.json",dict(job=job,entrypoint=entry,native_sha256=sha(HERE/"native.py")))
    expected_api=active["dashboard"]+"/api/serve/applications/"
    def ready():
        j=api.get_job_info(job)
        check(j.entrypoint==entry and not j.status.is_terminal(),"unexpected or failed stock model job")
        if not j.job_id:return None
        app=service+"-"+j.job_id
        apps=get(expected_api,token)["applications"]
        check(set(apps)<={app},"another application appeared")
        if app in apps and apps[app]["status"]=="RUNNING":return app
    app=None
    try:
        app=wait(ready,900)
        catalog=get(endpoint+"/v1/models")
        check([m["id"] for m in catalog["data"]]==[NAME],"unexpected served model")
        deployments=discover(active["dashboard"],token,app,endpoint,[NAME]);dep=deployments[NAME]
        cap=ServeCapacity(active["dashboard"],app,dep,token=token)
        _,_,secret=manager(active,token)
        keep(scope/"ready.json",dict(run=gen,job=job,application=app,endpoint=endpoint,models={NAME:NAME},management=MGMT,
                   versions=dict(**common["versions"],stock_serve=True,actual_proxy_mode=mode),
                   routing_env={"RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING":str(mode)}))
        keep(scope/"head.json",active["gcs"]);keep(scope/"npu-pods.json",pods)
        clean={k:v for k,v in model.items() if k!="runtime_env"}
        keep(scope/"models.json",{"args":{"llm_configs":[clean]}})
        if not (scope/"management.token").exists():os.link(secret,scope/"management.token")
        check(os.path.samefile(secret,scope/"management.token"),"wrong management capability")
        variables=dict(RIDE_RUN_DIR=str(scope),RIDE_SHAPE="native",RIDE_CAMPAIGN_DIR=str(profile),RIDE_HARDWARE_PROFILE="9460-ascend",RIDE_APPLICATION=app)
        os.environ.update(variables)
        def bind(action):
            subprocess.run([sys.executable,str(TOOLS/"binding.py"),action,str(root)],check=True)
        bind("create");bind("verify")
        for field in ("model","model_revision_sha256","tokenizer_sha256","npu_devices","workspace"):
            check(read(root/"binding.json")[field]==bound[field],"stock and original identity mismatch: "+field)
        if calibration:
            from measure import C,calibration_plan
            queue=[calibration_plan(i) for i in range(len(C["rate_grid"]))]
        else:
            queue=[r for r in validate_manifest(manifest)["jobs"] if r["arm"]=="ray-default"]
            check(len(queue)==81,"unexpected number of original native windows")
        # One stock-model application per setting, with the identical route and static capacity used in each native window.
        keep(profile/"protocol.json",dict(phase="calibration" if calibration else "matched-controls",original_seal=sha(origin),protocol_sha256=sha(TOOLS/"protocol.json"),original_binding=sha(original/"binding.json"),
              stock_binding=sha(root/"binding.json"),class_source=attest_server(active,token,app,True),mode=mode,jobs=queue))
        for idx,item in enumerate(queue):
            n=item["replicas"]
            live=cap.observe()
            if live["target"]!=n:
                receipt=cap.submit(live["target"],n,request_level_drain=True)
                keep(profile/(item["key"]+"-scale.json"),receipt)
            def stable():
                row=cap.observe()
                return row if row["target"]==row["ready"]==len(row["replicas"])==n and ray.available_resources().get("NPU",0)==4-n else None
            wait(stable,900)
            proof=attest(active,token,mode,app)
            keep(profile/(item["key"]+"-proxy.json"),proof)
            classes=attest_server(active,token,app,True)
            keep(profile/(item["key"]+"-classes.json"),classes)
            args=SimpleNamespace(model=NAME,tokenizer=model["model_loading_config"]["model_source"],application=app,dashboard=active["dashboard"],
                                 endpoint=endpoint,deployment=dep,ray_address=active["gcs"],runtime=None,management_token_file=None)
            folder=root/item["key"]
            asyncio.run(measure(args,item,folder))
            access_records.collect(folder,active["gcs"])
            result=batch(root,item)
            from measure import records,rows_for
            plan=list(rows_for(item["rate"],item["arrival_seconds"],item["seed"],item["key"]))
            def arrivals(path):
                return sorted(({k:r[k] for k in plan[0]} for r in records(path)),key=lambda v:v["index"])
            check(plan==arrivals(folder/"requests.jsonl"),"recorded stock arrivals differ from workload")
            if not calibration:check(arrivals(original/item["key"]/"requests.jsonl")==plan,"instrumented native arrivals differ")
            trace_hash=object_hash(plan)
            keep(profile/(item["key"]+"-paired.json"),dict(stock=result,instrumented=None if calibration else batch(original,item),
                 original_binding=sha(original/"binding.json"),stock_binding=sha(root/"binding.json"),input_sha256=trace_hash))
            write_atomic(profile/"checkpoint.json",dict(completed=idx+1,total=len(queue),last=item["key"],mode=mode))
            if calibration and not result["sustainable"]:break
    finally:
        job_info=api.get_job_info(job)
        check(job_info.entrypoint==entry,"refusing to remove a foreign stock Job")
        owner=service+"-"+job_info.job_id if job_info.job_id else None
        apps=get(expected_api,token)["applications"]
        check(set(apps)<={owner},"refusing removal of unrelated Serve application")
        if owner in apps:serve.delete(owner)
        if not job_info.status.is_terminal():api.stop_job(job)
        def reclaimed():
            if not api.get_job_status(job).is_terminal() or get(expected_api,token)["applications"] or ray.available_resources().get("NPU",0)!=4:return None
            rows=physical_state()
            return rows if not any(r["processes"] for r in rows) else None
        keep(scope/"physical-after.json",wait(reclaimed,300))
    return idx+1


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["run","submit","status"])
    p.add_argument("--expected-run",required=True);p.add_argument("--expected-runtime",required=True)
    args=p.parse_args()
    check(VARIANT,"instrumented candidate required")
    active,token=current(args.expected_run)
    _,state,_=manager(active,token);check(state["run_id"]==args.expected_runtime,"different Runtime")
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    api=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    name="ride-stock-controls-"+args.expected_run.split("-")[-1]+"-"+VARIANT[:12]
    entry=shlex.join([sys.executable,"-u",str(HERE/"shadow.py"),"run","--expected-run",args.expected_run,"--expected-runtime",args.expected_runtime])
    home=private(ARTIFACT/active["run"]/"stock-controls")
    if args.action=="submit":
        seen=[j for j in api.list_jobs() if j.submission_id==name]
        if seen:check(seen[0].entrypoint==entry,"another capsule owns this comparison")
        else:api.submit_job(submission_id=name,entrypoint=entry,entrypoint_num_cpus=0,entrypoint_resources={"node:__internal_head__":.001})
    if args.action!="run":
        j=api.get_job_info(name)
        print(json.dumps(dict(job=name,status=j.status.value,source=Path(shlex.split(j.entrypoint)[2]).parent.name,
               progress=[read(path) for path in sorted(home.glob("stock-proxy-*/checkpoint.json"))])));return
    matrix=STUDY/active["run"]
    marker=matrix/"orchestration/checkpoint.json"
    while not marker.is_file() or read(marker)["phase"] not in ("FINISHED","FINISHED_WITH_NEGATIVE_RESULTS"):time.sleep(15)
    result=read(marker)
    check(result["completed"]==324 and result["owner"] is None,"primary study incomplete or still owns resources")
    original=matrix/"study"
    check(sha(original/"frozen.json")==result["seal"],"changed frozen primary study")
    sys.path.insert(0,str(TOOLS))
    scopes=[p.parent for p in (matrix/"generations").glob("prod-*/application-owner.json") if read(p)["mode"]=="native"]
    check(scopes,"no verified native generation")
    baseline=scopes[0]
    cfg=stock_config(read(baseline/"config.json"),"ride-v01-9460-p6")
    manifest=read(original/"frozen.json");shared=read(baseline/"ready.json")
    # P6 finished tuned. Record tuned stock first, then switch the private proxy to upstream default.
    try:
        for mode in (0,1):run_mode(mode,active,token,args.expected_runtime,home,original,manifest,shared,api,cfg)
    finally:
        idle(active,token,args.expected_runtime)
        keep(home/"restored-proxy.json",configure(active,token,args.expected_runtime,0))
    keep(home/"completed.json",dict(original_seal=result["seal"],completed=162,modes=[0,1]))


if __name__=="__main__":
    os.umask(0o077)
    main()
