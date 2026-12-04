"""Register and stop one official observer/actuator Job without submitting an engine action."""
import hashlib
import json
import os
from pathlib import Path
import time

KINDS={"request":"request-throttling-managed","kv":"serve-kv","instance":"instance-serve-scaling"}


def exercise(role, *, sdk, scope, model_job, application, deployments, management, dashboard, endpoint, runtime_id,
             smoke, ensure_secret, save, wait_model, readback_jobs):
    from ride.sdk import PeerClient
    import ray
    active=[c for c in sdk.status()["controllers"] if c["job_status"] in ("PENDING","RUNNING")]
    name="qualification-"+role
    if any(c["id"]!=name for c in active):raise ValueError("another Controller is active")
    root=scope/"mods"/role
    root.mkdir(mode=0o700,parents=True,exist_ok=True)
    if (root/"stopped.json").exists():
        history=json.loads((root/"stopped.json").read_bytes())
        row=sdk.controllers.describe(name)
        if row["job_status"]!="STOPPED" or row["job_id"]!=history["job_id"]:raise ValueError("Mod history drift")
        wait_model();return history
    writer=root/"writer.token"
    if role=="kv":writer=scope/"kv-writer.token"
    else:ensure_secret(writer)
    common=dict(schema="ride.controller/v1",id=name,state_file=str(root/"state.sqlite"))
    if role=="request":
        observer=root/"reader.token";ensure_secret(observer)
        config=dict(role="requests",endpoint="http://127.0.0.1:18701",ride_endpoint=management,
                    control_token_file=str(writer),observer_token_file=str(observer),scheduler_interval_seconds=1,
                    metrics_interval_seconds=1,model_services={scope.name:{"endpoint":endpoint}})
    elif role=="kv":
        config=dict(role="serve-kv",endpoint=dashboard,application=application,deployment=deployments["qwen-0.5b"],
                    token_file=str(writer),writer=name,kv_action="reset_prefix_cache",guarded_model=True)
    else:
        config=dict(role="serve-instance",endpoint=dashboard,application=application,deployment=deployments["qwen-7b"],
                    token_file=str(writer),writer=name,maximum=2,request_level_drain=True)
    config.update(common)
    path=root/"config.json";save(path,config)
    fingerprint=hashlib.sha256(path.read_bytes()).hexdigest()
    spec=dict(id=name,type=KINDS[role],executor="ray",num_cpus=0,endpoint=config["endpoint"],
              configuration=str(path),configuration_sha256=fingerprint,resources={"node:__internal_head__":0.001},
              runtime_env={"env_vars":{"PATH":"/workspace/home/ride-production-260/venv/bin"+os.pathsep+os.environ["PATH"]}})
    ack=sdk.controllers.start(name,spec,operation_id="qual-"+runtime_id+"-"+role,expected_job_id=None)
    j=ack["job_id"];save(root/"job.json",{"name":name,"job_id":j,"config_sha256":fingerprint})
    try:
        deadline=time.monotonic()+180
        while time.monotonic()<deadline:
            mod=sdk.controllers.describe(name)
            if mod.get("job_id")!=j or mod.get("job_status") in ("FAILED","STOPPED","SUCCEEDED"):
                raise RuntimeError("Mod Job exited before healthy")
            if mod.get("ready"):break
            time.sleep(1)
        if not mod.get("ready"):raise TimeoutError("Mod failed to reach Ready")
        placement=readback_jobs(j)
        if role=="request":
            peer=PeerClient(config["endpoint"],timeout=5)
            identity=peer.get("/identity")
            snapshot={k:identity.get(k) for k in ("id","role","configuration_sha256","protocol_version")}
            if snapshot["id"]!=name or snapshot["configuration_sha256"]!=fingerprint:
                raise ValueError("request controller identity differs")
        elif role=="kv":
            from ride_serve_kv import name as actor_name,NAMESPACE
            snapshot=ray.get(ray.get_actor(actor_name(config),namespace=NAMESPACE).observe.remote(),timeout=15)
        else:
            from instance_controller.serve_actor import writer_name
            snapshot=ray.get(ray.get_actor(writer_name(application,config["deployment"]),namespace="ride-instance-mods").observe.remote(),
                             timeout=15)
        if role!="request" and snapshot.get("owner_uid")!=fingerprint:
            raise ValueError("actor observation belongs to another Mod binding")
        summarize={k:snapshot[k] for k in ("id","role","configuration_sha256","protocol_version","owner_uid","object","resource_version") if k in snapshot}
        before=wait_model()
        save(root/"observed.json",dict(job_id=j,model_job=model_job,placement=placement,snapshot=summarize,healthy=mod["ready"]))
    finally:
        current=sdk.controllers.describe(name)
        if current.get("job_id")==j:sdk.controllers.stop(name,expected_job_id=j)
    deadline=time.monotonic()+120
    while time.monotonic()<deadline and sdk.controllers.describe(name)["job_status"]!="STOPPED":
        time.sleep(1)
    if sdk.controllers.describe(name)["job_status"]!="STOPPED":raise RuntimeError("Mod Job did not stop")
    result=dict(role=role,job_id=j,model_job=model_job,registry_sha256=fingerprint,placement=placement,
                model_before_stop=before,model_after_stop=wait_model(),protected_smoke=smoke,job_status="STOPPED",
                engine_actions=0)
    save(root/"stopped.json",result)
    return result
