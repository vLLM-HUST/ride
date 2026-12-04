"""Real one-GPU Ray Serve LLM probe on an exclusively reserved worker."""
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import ray

def run(code):
    import hashlib
    import socket
    from pathlib import Path
    source = Path("/data/shared_upload/myc-ride-v01-4010838d")
    wheels = sorted(w for w in source.glob("*.whl") if not w.name.startswith(("vllm_hust_","ride_control_plane-","ride_queue_")) or any(k in w.name for k in ("ride_control_plane-0.3.4+ridev01.3-","ride_queue_activation_example-0.1.0+","vllm_hust_thunderagent_controller-0.1.5+")))
    print("WORKER",socket.gethostname(),os.environ.get("CUDA_VISIBLE_DEVICES"),len(wheels),flush=True)
    if not (source/"ingress.py").exists():
        raise RuntimeError("Pinned wheel bundle unavailable on worker")
    with tempfile.TemporaryDirectory(prefix="ride-rc-") as folder:
        lib = Path(folder)/"site"
        for wheel in wheels:
            with zipfile.ZipFile(wheel) as archive:
                for info in archive.infolist():
                    path=Path(archive.extract(info,lib))
                    if info.external_attr >> 16 & 0o111:
                        path.chmod(info.external_attr >> 16 & 0o777)
        (lib/"mb3_probe.py").write_text('from ray import serve\n@serve.deployment(ray_actor_options={"num_cpus":0})\nclass Probe:\n    def __call__(self):\n        return "policy-probe"\napp=Probe.bind()\n\ndef deployment_policy(ctx):\n    return 2,{}\n\ndef application_policy(contexts):\n    return {deployment:2 for deployment in contexts},{}\n')
        patch=(source/"ingress.py").read_bytes()
        assert hashlib.sha256(patch).hexdigest()=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
        (lib/"ray/llm/_internal/serve/core/ingress/ingress.py").write_bytes(patch)
        env={k:v for k,v in os.environ.items() if not k.startswith("RAY_")}
        env.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=__import__("secrets").token_hex(32),RIDE_INDEX='1',RIDE_RUN='paired-tm2',PYTHONPATH=str(lib), RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0", OMP_NUM_THREADS="1",TMPDIR=folder)
        subprocess.run([sys.executable,"-u","-c",code],check=True,env=env)

driver='import os,time,json,hashlib,inspect\nfrom pathlib import Path\nimport ray\nfrom ray import serve\nfrom ride.sdk import PeerClient\nfrom ray.serve._private import deployment_scheduler,replica,autoscaling_state\nfrom ray.dashboard.modules.serve import serve_head\nfrom ray.serve import schema,config\n\nout=Path("/data/shared_upload/myc-ride-v01-4010838d")/"e0policy02"\nout.mkdir(exist_ok=False)\nrecords=[]\ndef log(event,value):\n    records.append(dict(event=event,value=value))\n    (out/"effects.jsonl").write_text("".join(json.dumps(r)+"\\n" for r in records))\n    print("E0",event,str(value)[:200],flush=True)\ninfo=ray.init(address="local",num_cpus=2,num_gpus=0,include_dashboard=True,dashboard_host="127.0.0.1",dashboard_port=18792,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")\npeer=PeerClient("http://127.0.0.1:18792",timeout=10,token=os.environ.get("RAY_AUTH_TOKEN"))\ntry:\n    log("modules",{m.__name__:hashlib.sha256(Path(inspect.getfile(m)).read_bytes()).hexdigest() for m in (deployment_scheduler,replica,autoscaling_state,serve_head,schema,config)})\n    serve.start(http_options={"host":"127.0.0.1","port":18793,"request_timeout_s":None})\n    for scope in ("deployment","application"):\n        name="policy-"+scope\n        cfg=dict(min_replicas=1,max_replicas=2,initial_replicas=1,upscale_delay_s=0,downscale_delay_s=0,metrics_interval_s=1)\n        app=dict(import_path="mb3_probe.app",name=name,route_prefix="/"+name)\n        policy=dict(policy_function="mb3_probe."+scope+"_policy")\n        if scope=="deployment":cfg["policy"]=policy\n        else:app["autoscaling_policy"]=policy\n        app["deployments"]=[dict(name="Probe",autoscaling_config=cfg)]\n        __import__("requests").put("http://127.0.0.1:18792/api/serve/applications/",json={"applications":[app]},headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]},timeout=15).raise_for_status()\n        end=time.monotonic()+100\n        while time.monotonic()<end:\n            row=peer.get("/api/serve/applications/")["applications"].get(name,{})\n            dep=row.get("deployments",{}).get("Probe",{})\n            ready=[r["replica_id"] for r in dep.get("replicas",[]) if r["state"]=="RUNNING"]\n            if len(ready)==2:break\n            time.sleep(1)\n        else:raise RuntimeError(str(row.get("message"))[-1200:])\n        log(scope,dict(target=dep["target_num_replicas"],ready=ready,policy=app))\nfinally:ray.shutdown()\n'
ray.init(address="auto")
ray.get(ray.remote(num_cpus=2,num_gpus=0,max_retries=0,resources={'node:10.72.0.168':0.001})(run).remote(driver))
