import os,time,json,hashlib,inspect
from pathlib import Path
import ray
from ray import serve
from ride.sdk import PeerClient
from ray.serve._private import deployment_scheduler,replica,autoscaling_state
from ray.dashboard.modules.serve import serve_head
from ray.serve import schema,config

out=Path("/data/shared_upload/myc-ride-v01-4010838d")/"e0policy01"
out.mkdir(exist_ok=False)
records=[]
def log(event,value):
    records.append(dict(event=event,value=value))
    (out/"effects.jsonl").write_text("".join(json.dumps(r)+"\n" for r in records))
    print("E0",event,str(value)[:200],flush=True)
info=ray.init(address="local",num_cpus=2,num_gpus=0,include_dashboard=True,dashboard_host="127.0.0.1",dashboard_port=18792,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")
peer=PeerClient("http://127.0.0.1:18792",timeout=10,token=os.environ.get("RAY_AUTH_TOKEN"))
try:
    log("modules",{m.__name__:hashlib.sha256(Path(inspect.getfile(m)).read_bytes()).hexdigest() for m in (deployment_scheduler,replica,autoscaling_state,serve_head,schema,config)})
    serve.start(http_options={"host":"127.0.0.1","port":18793,"request_timeout_s":None})
    for scope in ("deployment","application"):
        name="policy-"+scope
        cfg=dict(min_replicas=1,max_replicas=2,initial_replicas=1,upscale_delay_s=0,downscale_delay_s=0,metrics_interval_s=1)
        app=dict(import_path="mb3_probe.app",name=name,route_prefix="/"+name)
        policy=dict(policy_function="mb3_probe."+scope+"_policy")
        if scope=="deployment":cfg["policy"]=policy
        else:app["autoscaling_policy"]=policy
        app["deployments"]=[dict(name="Probe",autoscaling_config=cfg)]
        peer.call("PUT","/api/serve/applications/",{"applications":[app]})
        end=time.monotonic()+100
        while time.monotonic()<end:
            row=peer.get("/api/serve/applications/")["applications"].get(name,{})
            dep=row.get("deployments",{}).get("Probe",{})
            ready=[r["replica_id"] for r in dep.get("replicas",[]) if r["state"]=="RUNNING"]
            if len(ready)==2:break
            time.sleep(1)
        else:raise RuntimeError(str(row.get("message"))[-1200:])
        log(scope,dict(target=dep["target_num_replicas"],ready=ready,policy=app))
finally:ray.shutdown()
