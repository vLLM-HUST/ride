"""Attach or remove the mixed-load test Mods on an already-owned release deployment."""
import argparse
import json
import os
from pathlib import Path
import secrets
from urllib.parse import urlsplit

from measure import check, digest, read, scoped, write
from hooks import wait_until


def setup(scope,root,expected,port,precheck_only=False):
    import ray
    from ride.sdk import RideClient
    from ride.sdk.serve_capacity import ServeCapacity

    ready=read(scope/"ready.json")
    check(scope.is_dir() and not scope.is_symlink() and scope.stat().st_uid==os.getuid()
          and scope.stat().st_mode & 0o077==0,"scope must be private and owned")
    check(ready["run"]==scope.name==expected,"wrong release run")
    check({"qwen-0.5b","qwen-7b"}==set(ready["models"]),"two-model mixed profile required")
    root.mkdir(parents=True,exist_ok=True)
    work=root/"fixture"
    runtime=RideClient(ready["management"],token=(scope/"management.token").read_text().strip(),timeout=10)
    state=runtime.status()
    check(not [r for r in state["controllers"] if r["job_status"] in ("RUNNING","PENDING")],"other Mods already attached")
    model,=[r for r in state["model_services"] if r["job_id"]==ready["job"] and r["ready"] and r["endpoint"]==ready["endpoint"]]
    gcs=read(scope/"head.json")
    ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
    from mixed_target import model_sources,prepare
    config=read(scope/"models.json")
    hardware=prepare(ray,scope,root,ready,config,gcs,create=precheck_only)
    work.mkdir(mode=0o700,exist_ok=False)
    dashboard=os.environ.get("RIDE_DASHBOARD_URL","http://127.0.0.1:18675")
    auth=os.environ["RAY_AUTH_TOKEN"]
    active_model="qwen-7b";cache_model="qwen-0.5b"
    types={"request":"request-throttling-managed","kv":"serve-kv","instance":"instance-serve-scaling"}
    from model_deployments import discover
    model_keys=discover(dashboard,auth,ready["application"],ready["endpoint"],[active_model,cache_model])
    active=model_keys[active_model];cache=model_keys[cache_model]
    actual,dep=ServeCapacity.discover(dashboard,urlsplit(ready["endpoint"]).path,deployment=active,token=auth)
    check(actual==ready["application"] and dep==active,"different model application")
    epoch=ServeCapacity(dashboard,actual,active,token=auth).epoch
    request_url="http://127.0.0.1:"+str(port)
    writer=scope/"kv-writer.token"
    check(writer.is_file() and not writer.is_symlink() and writer.stat().st_mode & 0o077==0,"missing private guarded KV credential")
    secret_dir=scope/"mixed-credentials"
    secret_dir.mkdir(mode=0o700)
    observer=secret_dir/"request-observer"
    writers={"request":secret_dir/"request-writer","instance":secret_dir/"instance-writer","kv":writer}
    for file in (observer,writers["request"],writers["instance"]):
        with os.fdopen(os.open(file,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"w") as f:f.write(secrets.token_hex(32))
    op=expected+"-mixed"
    configs=dict(request=dict(role="requests",endpoint=request_url,ride_endpoint=ready["management"],control_token_file=str(writers["request"]),
                              observer_token_file=str(observer),scheduler_interval_seconds=1,metrics_interval_seconds=1,
                              model_services={model["id"]:{"endpoint":ready["endpoint"]}}),
                 kv=dict(role="serve-kv",endpoint=dashboard,application=actual,deployment=cache,token_file=str(writer),
                         writer=op,kv_action="reset_prefix_cache",guarded_model=True),
                 instance=dict(role="serve-instance",endpoint=dashboard,application=actual,deployment=active,token_file=str(writers["instance"]),
                               writer=op,maximum=2,request_level_drain=True))
    from request_precheck import STREAM_CANDIDATES,binding,qualify
    traffic_config=next(r for r in config["args"]["llm_configs"] if r["model_loading_config"]["model_id"]==active_model)
    requested=binding(ready,gcs,actual,active,active_model,dashboard,traffic_config)
    if precheck_only:
        check(requested and ready["request_wheel_sha256"] in STREAM_CANDIDATES,"targeted stream check needs the exact verified candidate")
    if hardware is not None:
        ray_stats=requested is not None and requested[0].get("engine_sampler")!="replica-registry"
        check(ray_stats==(traffic_config.get("log_engine_metrics") is True),
              "Request metrics qualification and Ray engine metrics setting disagree")
    if requested:configs["request"]["model_services"][model["id"]]["metrics"]=requested[0]
    cfg=dict(dedicated_fault_injection=True,exclusive_cache_target=True,workspace=state["workspace"],runtime_id=state["run_id"],
             runtime=ready["management"],management_token_file=str(scope/"management.token"),writer_token_files={role:str(file) for role,file in writers.items()},writer=op,
             operation_prefix=op,ray_address=gcs,gcs=gcs,model_job=ready["job"],model_resource=model["id"],application=actual,
             model_endpoint=ready["endpoint"],traffic_deployment=active,kv_deployment=cache,traffic_model=active_model,kv_model=cache_model,
             request_endpoint=request_url,dashboard=dashboard,epoch=epoch,tokenizer=model_sources(config)[active_model],
             controller_jobs={})
    if hardware is not None:cfg["mixed_target"]=hardware
    write(work/"scope.json",{k:cfg[k] for k in ("runtime","runtime_id","workspace","operation_prefix","management_token_file","model_job","model_resource")})
    for role,c in configs.items():
        name=op+"-"+role
        c.update(schema="ride.controller/v1",id=name,state_file=str(work/(name+".sqlite")))
        path=work/(name+".json");write(path,c)
        spec=dict(id=name,type=types[role],endpoint=c["endpoint"],configuration=str(path),
                  configuration_sha256=digest(path),executor="ray",num_cpus=0,resources={"node:__internal_head__":.001})
        if role=="request" and requested:
            spec["runtime_env"]=requested[1]
            verify_stream=STREAM_CANDIDATES.get(ready["request_wheel_sha256"])
            qualify(runtime,work,c,spec,cfg,requested[0],requested[2],verify_stream=verify_stream)
            if verify_stream:
                from stream_precheck import early_close
                early_close(runtime,work,c,spec,cfg,requested[0],verify_stream)
            if precheck_only:
                write(work/"precheck-only.json",dict(scope=expected,model_job=ready["job"],wheel=ready["request_wheel_sha256"],formal_mods_started=False))
                return
        operation=op+"-register-"+role
        write(work/(role+"-intent.json"),dict(operation_id=operation,spec=spec))
        job=runtime.controllers.start(name,spec,expected_job_id=None,operation_id=operation)["job_id"]
        write(work/(role+"-job.json"),dict(job_id=job,id=name,type=types[role]))
        def live():
            r=runtime.controllers.describe(name)
            if r["job_id"]!=job or r["job_status"] in ("FAILED","STOPPED","SUCCEEDED"):
                raise RuntimeError("Scoped controller failed: "+name)
            return r["ready"]
        wait_until(live,120)
        if role=="request" and requested:
            from ride.sdk import PeerClient
            module=requested[2]
            peer=PeerClient(c["endpoint"],timeout=8)
            identity=peer.get("/identity")
            check(identity["id"]==name and identity["configuration_sha256"]==digest(path)
                  and identity["source_sha256"]["ray_metrics.py"]==module
                  and peer.get("/status")["members"][model["id"]]["phase"]=="inactive","formal Request Mod identity or initial state differs")
            if verify_stream:
                check(all(identity["source_sha256"].get("ride_managed_original.py" if n=="upstream.py" else n)==h for n,h in verify_stream.items()) and
                      peer.get("/status")["unknown_requests"]==0,"new formal Request Mod lacks verified stream accounting")
            write(work/"request-initial-state.json",dict(id=name,job_id=job,phase="inactive",module_sha256=module))
        cfg["controller_jobs"][role]=dict(id=name,job_id=job,type=types[role],spec=spec,configuration_sha256=digest(path))
    write(root/"operator.json",cfg)


def remove(root):
    from ride.sdk import RideClient
    work=root/"fixture"
    scope=read(work/"scope.json")
    client=RideClient(scope["runtime"],token=Path(scope["management_token_file"]).read_text().strip(),timeout=10)
    status=client.status()
    check(status["run_id"]==scope["runtime_id"] and status["workspace"]==scope["workspace"],"Runtime changed before removal")
    check(client.models.describe(scope["model_resource"])["job_id"]==scope["model_job"],"model ownership changed")
    for role in ("instance","kv","request","precheck","precheck-cancel"):
        intent=work/(role+"-intent.json")
        if not intent.exists() or (work/(role+"-removed.json")).exists():continue
        record=work/(role+"-job.json")
        if record.exists():job=read(record)["job_id"]
        else:
            # Lost submission responses remain explicit. The operator reconciles by operation ID.
            detail=client.operation(read(intent)["operation_id"])
            job=detail.get("job_id")
            check(isinstance(job,str) and job,"unknown submission state; inspect "+str(intent))
        if role in ("kv","precheck","request") and (work/(role+"-restarted-job.json")).is_file():
            job=read(work/(role+"-restarted-job.json"))["job_id"]
        elif role in ("precheck","request") and (work/(role+"-restart-intent.json")).is_file():
            detail=client.operation(read(work/(role+"-restart-intent.json"))["operation_id"])
            check(detail.get("job_id"),"unresolved precheck restart")
            job=detail["job_id"]
        name=read(intent)["spec"]["id"]
        row=client.controllers.describe(name)
        check(row["job_id"]==job,"refusing to stop a replaced controller")
        if row["job_status"] in ("PENDING","RUNNING"):
            client.controllers.stop(name,expected_job_id=job)
        def terminal():
            r=client.controllers.describe(name)
            return r if r["job_id"]==job and r["job_status"] in ("STOPPED","SUCCEEDED","FAILED") else None
        terminal_row=wait_until(terminal,120)
        dest=work/(role+"-removed.json")
        if not dest.exists():write(dest,{k:terminal_row[k] for k in ("id","job_id","job_status")})
        # Only arm-owned keys are removed. The model-side KV credential belongs to the release.
    private_dir=Path(scope["management_token_file"]).parent/"mixed-credentials"
    if private_dir.exists():
        for name in ("request-observer","request-writer","instance-writer"):
            (private_dir/name).unlink(missing_ok=True)
        private_dir.rmdir()


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=["setup","remove"]);p.add_argument("--root",type=Path,required=True)
    p.add_argument("--scope",type=Path,default=os.getenv("RIDE_RUN_DIR"));p.add_argument("--expected-run");p.add_argument("--request-port",type=int,default=18701)
    p.add_argument("--precheck-only",action="store_true")
    a=p.parse_args()
    a.root=scoped(a.root)
    if a.scope:a.scope=scoped(a.scope)
    if a.action=="setup":
        check(a.scope and a.expected_run and 0<a.request_port<65536,"scope and exact release run required")
        setup(a.scope.resolve(),a.root.resolve(),a.expected_run,a.request_port,precheck_only=a.precheck_only)
    else:remove(a.root.resolve())
