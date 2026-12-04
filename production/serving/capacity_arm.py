"""Prepare one frozen all-off, observation-only or actual request Mod comparison."""
import argparse
import json
import os
from pathlib import Path
import secrets
import sys
import time
from urllib.parse import urlsplit

from hooks import wait_until
from measure import check, digest, read, scoped, write


def valid_sample(row, now):
    cache=row.get("cache_config") or {}
    metric=row.get("metrics") or {}
    try:
        return (row["healthy"] is True and row["monitoring"] is True and
                cache["block_size"]>0 and cache["num_gpu_blocks"]>0 and
                cache["total_tokens_capacity"]==cache["block_size"]*cache["num_gpu_blocks"] and
                metric["num_requests_running"]>=0 and metric["num_requests_waiting"]>=0 and
                0<=metric["kv_cache_usage_perc"]<=1 and 0<=now-metric["last_updated"]<=15)
    except (KeyError,TypeError):
        return False


def attest_request(endpoint, backend, model, state_dir, binding, count, candidate):
    import httpx
    with httpx.Client(trust_env=False,timeout=5) as client:
        def read_json(path):
            response=client.get(endpoint+path)
            response.raise_for_status()
            return response.json()
        identity=read_json("/identity")
        member=read_json("/status")["members"][model["id"]]
        check(member["job_id"]==model["job_id"] and member["phase"]=="active","wrong Request membership")
        sampling=[]
        latest={}
        def poll():
            nonlocal latest
            latest=read_json("/metrics")["backends"].get(backend,{})
            if binding:
                engine=read_json("/status")["engine_metrics"].get(model["id"],{})
                sample=engine.get("last_observation") or {}
                if not (engine.get("source")=="ray-serve-vllm" and engine.get("healthy") and
                        all(sample.get(k)==binding[k] for k in ("application","deployment","model")) and
                        latest.get("healthy") and latest.get("monitoring") and sample.get("kv_capacity_tokens",0)>0 and
                        0<=sample.get("kv_usage_fraction",-1)<=1 and sample.get("running_requests",-1)>=0 and
                        sample.get("waiting_requests",-1)>=0 and 0<=time.time()-sample.get("sampled_at",0)<=15):
                    return False
                header={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]}
                result=client.get(binding["dashboard"]+"/api/serve/applications/",headers=header)
                result.raise_for_status()
                app=result.json()["applications"][binding["application"]]
                actual=app["deployments"][binding["deployment"]]["replicas"]
                fields=("replica_id","worker_id","node_id")
                ids=lambda rows:{tuple(r[k] for k in fields) for r in rows}
                if not (len(actual)==count and all(r["state"]=="RUNNING" for r in actual) and
                        app["last_deployed_time_s"]==sample["deployed_at"] and ids(actual)==ids(sample["replicas"])):
                    return False
                if binding.get("geometry_dir") and sample.get("geometry_source")!="engine-init-record":return False
                if binding.get("engine_sampler") and sample.get("dynamic_source")!=binding["engine_sampler"]:return False
                latest=dict(engine=engine,replicas=sample["replicas"],timestamp=sample["sampled_at"])
            else:
                if not valid_sample(latest,time.time()):return False
                latest=dict(latest,timestamp=latest["metrics"]["last_updated"])
            if not sampling or latest["timestamp"]>sampling[-1]["timestamp"]:
                sampling.append(latest)
            return len(sampling)>=2
        try:
            wait_until(poll,75)
        finally:
            write(state_dir/"request-health.json",dict(member=member,identity=identity,backend=backend,
                  observed=time.time(),samples=sampling,last_sample=latest))
        if candidate:
            check(identity["source_sha256"].get("ray_metrics.py")==candidate["metrics_source_sha256"],
                  "live Request source code differs")
            if candidate.get("verify_sse_termination"):
                check(all(identity["source_sha256"].get(name)==candidate["source_sha256"][name] for name in
                          ("requests.py","sse_terminal.py","ray_metrics.py","geometry_server.py","geometry.py")),
                      "live Request Mod does not match the candidate SSE/metrics sources")
        return identity


def prepare(scope,root,manifest_sha,key,preflight=False):
    import ray
    from instance_controller.serve_actor import writer_name
    from ride.sdk import RideClient,PeerClient,StateClient,make_action
    from ride.sdk.serve_capacity import ServeCapacity

    if preflight:
        check(key=="request-preflight" and digest(root/"binding.json")==manifest_sha,"preflight binding mismatch")
        item={"arm":"ride-request","replicas":1}
    else:
        frozen=read(root/"frozen.json")
        check(digest(root/"frozen.json")==manifest_sha and frozen["binding"]==digest(root/"binding.json"),"frozen workload mismatch")
        item,=[v for v in frozen["jobs"] if v["key"]==key]
    arm=item["arm"];n=item["replicas"]
    check(os.getenv("RIDE_SHAPE")==("native" if arm=="ray-default" else "capacity"),"wrong live release profile for frozen arm")
    ready=read(scope/"ready.json")
    check(scope.name==ready["run"] and set(ready["models"])=={"qwen-0.5b"},"expected owned single-model release shape")
    state_dir=root/("setup-"+key); state_dir.mkdir(mode=0o700)
    private=scope/"management.token"
    runtime=RideClient(ready["management"],token=private.read_text().strip(),timeout=10)
    state=runtime.status()
    check(read(root/"binding.json")["workspace"]==state["workspace"],"wrong workspace")
    if arm=="ray-default":
        check(ready["job"]=="ride-native-"+scope.name and not any(r["job_status"] in ("PENDING","RUNNING") for r in state["model_services"]),"native control path differs")
        model={"id":urlsplit(ready["endpoint"]).path.lstrip("/"),"job_id":ready["job"]}
    else:
        model,=[r for r in state["model_services"] if r.get("job_id")==ready["job"] and r["ready"] and r["endpoint"]==ready["endpoint"]]
    active=[r for r in state["controllers"] if r["job_status"] in ("RUNNING","PENDING")]
    check(not active,"remove the previous scoped Mods before changing arms")
    history={r["id"]:r["job_id"] for r in state["controllers"]}
    gcs=read(scope/"head.json")
    ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
    check(ray.get_runtime_context().gcs_address==gcs,"wrong cluster")
    dashboard=os.environ.get("RIDE_DASHBOARD_URL","http://127.0.0.1:18675")
    token=os.environ["RAY_AUTH_TOKEN"]
    route=urlsplit(ready["endpoint"]).path
    from model_deployments import discover
    keys=discover(dashboard,token,ready["application"],ready["endpoint"],ready["models"])
    actual,dep=ServeCapacity.discover(dashboard,route,deployment=keys[next(iter(ready["models"]))],token=token)
    check(actual==ready["application"],"different application")
    cap=ServeCapacity(dashboard,actual,dep,token=token)
    secret_dir=scope/"benchmark-credentials"/key
    secret_dir.mkdir(parents=True,mode=0o700)
    request_token=secret_dir/"request-writer"
    instance_token=secret_dir/"instance-writer"
    kv_token=secret_dir/"kv-writer"
    observer=secret_dir/"request-observer"
    for p in (request_token,instance_token,kv_token,observer):
        with os.fdopen(os.open(p,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"w") as f:f.write(secrets.token_hex(32))
    holder=scope.name+"-benchmark"
    ledger=state_dir/"owned.jsonl"

    def start(role,kind,config):
        name=scope.name+"-perf-"+role
        path=state_dir/(name+".json")
        config.update(schema="ride.controller/v1",id=name,state_file=str(state_dir/(role+".sqlite")))
        write(path,config)
        spec=dict(id=name,type=kind,endpoint=config["endpoint"],configuration=str(path),configuration_sha256=digest(path),
                  executor="ray",num_cpus=0,resources={"node:__internal_head__":.001})
        candidate=ready.get("versions",{}).get("request_mod")
        if kind=="request-throttling-managed" and candidate:
            overlay=Path(candidate["overlay"])
            check(overlay.is_dir(),"missing immutable Request package overlay")
            spec["runtime_env"]={"env_vars":{"PYTHONPATH":str(overlay)+os.pathsep+os.environ.get("PYTHONPATH",""),
                                              "PATH":str(Path(sys.executable).parent)+os.pathsep+os.environ["PATH"]}}
        operation=key+"-"+name
        write(state_dir/(role+"-intent.json"),dict(id=name,operation_id=operation))
        result=runtime.controllers.start(name,spec,expected_job_id=history.get(name),operation_id=operation)
        with ledger.open("a") as out:out.write(json.dumps(dict(id=name,job_id=result["job_id"]))+"\n")
        def live():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==result["job_id"] and row["job_status"] not in ("FAILED","STOPPED","SUCCEEDED"),"fixture lost a Mod")
            return row["ready"]
        wait_until(live,120)
        return name,result["job_id"],spec

    if arm=="ray-default":
        current=cap.observe()
        check(current["ready"]==current["target"]==len(current["replicas"]),"unstable native capacity")
        if current["target"]!=n:
            write(state_dir/"native-scale.json",cap.submit(current["target"],n,request_level_drain=True))
            wait_until(lambda:cap.observe()["ready"]==cap.observe()["target"]==len(cap.observe()["replicas"])==n,300)
    elif cap.observe()["ready"]!=n or cap.observe()["target"]!=n:
        name,job,spec=start("instance","instance-serve-scaling",dict(role="serve-instance",endpoint=dashboard,application=actual,
                deployment=dep,maximum=4,writer=holder,token_file=str(instance_token),request_level_drain=True))
        actor=ray.get_actor(writer_name(actual,dep),namespace="ride-instance-mods")
        snap=ray.get(actor.observe.remote());check(snap["owner_uid"]==spec["configuration_sha256"],"wrong capacity writer")
        action=make_action(snap,"set_capacity",dict(target=n),operation_id=key+"-set",actor_id=holder)
        write(state_dir/"capacity.json",ray.get(actor.apply.remote(action,instance_token.read_text())))
        def at_target():
            s=cap.observe()
            return s if s["ready"]==s["target"]==len(s["replicas"])==n else None
        write(state_dir/"ready-capacity.json",wait_until(at_target))
        runtime.controllers.stop(name,expected_job_id=job)
        wait_until(lambda:runtime.controllers.describe(name)["job_status"]=="STOPPED",120)
    endpoint=ready["endpoint"]
    if arm=="ride-noop":
        check(read(root/"binding.json")["noop_type"]=="serve-kv","noop arm identity differs")
        start("observer","serve-kv",dict(role="serve-kv",endpoint=dashboard,application=actual,deployment=dep,
                                        writer=holder,token_file=str(kv_token),kv_action="observe"))
    elif arm=="ride-request":
        check(read(root/"binding.json")["request_type"]=="request-throttling-managed","request arm identity differs")
        endpoint="http://127.0.0.1:18701"
        service={"endpoint":ready["endpoint"]}
        candidate=ready.get("versions",{}).get("request_mod")
        if candidate:
            service["metrics"]=dict(type=candidate["metrics_type"],gcs=gcs,dashboard=dashboard,application=actual,
                                    deployment=dep,model=next(iter(ready["models"])))
            if candidate.get("server_class"):
                path=Path(ready["request_geometry_dir"])
                check(path.is_dir() and not path.is_symlink() and path.stat().st_uid==os.getuid() and
                      not path.stat().st_mode&0o077,"invalid scoped read-only engine geometry")
                service["metrics"]["geometry_dir"]=str(path)
                if candidate.get("engine_sampler"):service["metrics"]["engine_sampler"]=candidate["engine_sampler"]
        start("request","request-throttling-managed",dict(role="requests",endpoint=endpoint,ride_endpoint=ready["management"],
                  control_token_file=str(request_token),observer_token_file=str(observer),scheduler_interval_seconds=1,
                  metrics_interval_seconds=1,model_services={model["id"]:service}))
        peer=StateClient(PeerClient(endpoint,token=request_token.read_text(),timeout=10))
        snap=peer.observe_instance(model["id"])
        action=make_action(snap,"activate",dict(replica=model["id"],job_id=model["job_id"],endpoint=ready["endpoint"]),
                           operation_id=key+"-activate",actor_id=holder)
        write(state_dir/"activate.json",peer.apply(action))
        identity=attest_request(endpoint,ready["endpoint"],model,state_dir,service.get("metrics"),n,candidate)
        if candidate:check(identity["version"]==candidate["version"].split("+")[0],"wrong live Request implementation")
    write(state_dir/"arm.json",dict(endpoint=endpoint,application=actual,deployment=dep,model=next(iter(ready["models"])),
                                   arm=arm,replicas=n,workspace=state["workspace"],runtime=ready["management"],
                                   runtime_id=state["run_id"],model_job=ready["job"]))
    return endpoint


def cleanup(scope,root,key):
    from ride.sdk import RideClient
    d=root/("setup-"+key)
    ready=read(scope/"ready.json")
    client=RideClient(ready["management"],token=(scope/"management.token").read_text().strip(),timeout=10)
    state=client.status()
    if os.getenv("RIDE_SHAPE")=="native":
        check(ready["job"]=="ride-native-"+scope.name and not any(r["job_status"] in ("PENDING","RUNNING") for r in state["model_services"]),"wrong native release")
    else:
        check(any(r["job_id"]==ready["job"] and r["ready"] for r in state["model_services"]),"wrong fixture release")
    ledger=d/"owned.jsonl"
    jobs={r["id"]:r["job_id"] for r in map(json.loads,ledger.read_text().splitlines())} if ledger.exists() else {}
    for p in d.glob("*-intent.json"):
        intent=read(p)
        if intent["id"] not in jobs:
            row=client.operation(intent["operation_id"])
            check(isinstance(row.get("job_id"),str),"ambiguous prior submit; do not mutate")
            jobs[intent["id"]]=row["job_id"]
    for name,job in reversed(list(jobs.items())):
        row=client.controllers.describe(name)
        check(row["job_id"]==job,"cannot stop another Job")
        if row["job_status"] in ("PENDING","RUNNING"):client.controllers.stop(name,expected_job_id=job)
        wait_until(lambda:client.controllers.describe(name)["job_status"] in ("STOPPED","SUCCEEDED","FAILED"),120)
    for n in ("request-writer","instance-writer","kv-writer","request-observer"):
        (scope/"benchmark-credentials"/key/n).unlink(missing_ok=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=["prepare","remove","preflight"]);p.add_argument("root",type=Path)
    p.add_argument("--scope",type=Path,default=os.getenv("RIDE_RUN_DIR"));p.add_argument("--key",required=True)
    p.add_argument("--manifest-sha256")
    a=p.parse_args()
    check(a.scope and all(c.isalnum() or c in ".-_" for c in a.key),"exact scope and workload key required")
    if a.action in ("prepare","preflight"):print(prepare(scoped(a.scope),scoped(a.root),a.manifest_sha256,a.key,preflight=a.action=="preflight"))
    else:cleanup(scoped(a.scope),scoped(a.root),a.key)
