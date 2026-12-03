"""Real one-GPU Ray Serve LLM probe on an exclusively reserved worker."""
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import ray

def run(code, role, run_id, token):
    import hashlib
    import socket
    from pathlib import Path
    source = Path("/data/shared_upload/myc-ride-v01-4010838d")
    wheels = sorted(w for w in source.glob("*.whl") if not w.name.startswith("ride_control_plane-") or "+ridev01.2-" in w.name)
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
        patch=(source/"ingress.py").read_bytes()
        assert hashlib.sha256(patch).hexdigest()=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
        (lib/"ray/llm/_internal/serve/core/ingress/ingress.py").write_bytes(patch)
        env={k:v for k,v in os.environ.items() if not k.startswith("RAY_")}
        env.update(RAY_AUTH_MODE='token',RAY_AUTH_TOKEN=token,RIDE_ROLE=role,RIDE_RUN=run_id,PYTHONPATH=str(lib), RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0", OMP_NUM_THREADS="1",TMPDIR=folder)
        subprocess.run([sys.executable,"-u","-c",code],check=True,env=env)


driver='"""Run inside the isolated Ray 2.60 interpreter on each reserved worker."""\nimport json, os, signal, subprocess, sys, time\nfrom pathlib import Path\nimport ray\nfrom ray import serve\nroot=Path("/data/shared_upload/myc-ride-v01-4010838d")\nrun=root/os.environ["RIDE_RUN"]\nrun.mkdir(exist_ok=True)\nassert ray.__version__=="2.60.0"\ndef wait(predicate,seconds):\n    end=time.monotonic()+seconds\n    while not predicate():\n        if time.monotonic()>end: raise TimeoutError("Cluster operation timed out")\n        time.sleep(1)\nimport socket\ndef free_port():\n    with socket.socket() as sock:\n        sock.bind(("",0))\n        return sock.getsockname()[1]\ncommon=["--num-cpus=4","--num-gpus=1","--object-store-memory=134217728","--min-worker-port=30800","--max-worker-port=30999"]+[option+"="+str(free_port()) for option in ["--ray-client-server-port","--dashboard-agent-grpc-port","--dashboard-agent-listen-port","--metrics-export-port"]]\nif os.environ["RIDE_ROLE"]=="worker":\n    wait(lambda:(run/"head").exists() or (run/"finished").exists(),240)\n    if (run/"finished").exists(): sys.exit()\n    cmd=[sys.executable,"-m","ray.scripts.scripts","start","--block","--address="+(run/"head").read_text()]+common\n    process=subprocess.Popen(cmd,start_new_session=True)\n    try:\n        wait(lambda:(run/"finished").exists() or process.poll() is not None,5400)\n        if process.poll() is not None: raise RuntimeError(f"worker exited {process.returncode}")\n    finally:\n        if process.poll() is None:\n            os.killpg(process.pid,signal.SIGTERM)\n            process.wait(timeout=45)\nelse:\n    ip=socket.gethostbyname(socket.gethostname())\n    gcs=free_port()\n    address=f"{ip}:{gcs}"\n    cmd=[sys.executable,"-m","ray.scripts.scripts","start","--head","--block","--node-ip-address="+ip,"--port="+str(gcs),"--dashboard-host=127.0.0.1","--dashboard-port=18675","--temp-dir="+os.environ["TMPDIR"]+"/r"]+common\n    process=subprocess.Popen(cmd,start_new_session=True)\n    try:\n        def ready():\n            if process.poll() is not None:raise RuntimeError("Dedicated head exited")\n            with socket.socket() as sock:return sock.connect_ex(("127.0.0.1",18675))==0\n        wait(ready,90)\n        info=ray.init(address=address)\n        (run/"head.tmp").write_text(address)\n        (run/"head.tmp").replace(run/"head")\n        wait(lambda:ray.cluster_resources().get("GPU")==2,180)\n        print("INNER_RESOURCE",json.dumps(ray.cluster_resources()),flush=True)\n        serve.start(http_options={"host":"127.0.0.1","port":18671,"request_timeout_s":None})\n        import urllib.request,hashlib\n        from ray.job_submission import JobSubmissionClient\n        api=JobSubmissionClient("http://127.0.0.1:18675")\n        from ride.runtime import Runtime\n        from ride.server import handler\n        from ride.sdk import RideClient\n        from http.server import ThreadingHTTPServer\n        import threading\n        class DiagnosticJobs(JobSubmissionClient):\n            def submit_job(self,**kwargs):\n                try:return super().submit_job(**kwargs)\n                except Exception as error:\n                    print("SUBMIT_ERROR",type(error).__name__,str(error).replace(os.environ["RAY_AUTH_TOKEN"],"[redacted]")[:2400],flush=True)\n                    raise\n        runtime=Runtime({"workspace":"myc-ride-v01-four","state_file":str(run/"state.json"),"ray_address":"http://127.0.0.1:18675"},client=DiagnosticJobs("http://127.0.0.1:18675",headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]}))\n        server=ThreadingHTTPServer(("127.0.0.1",18676),handler({},runtime))\n        threading.Thread(target=server.serve_forever,daemon=True).start()\n        management=RideClient("http://127.0.0.1:18676",timeout=15)\n        def cfg(model,path,count):\n            return {"model_loading_config":{"model_id":model,"model_source":path},"deployment_config":{"num_replicas":count},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"num_gpu_blocks_override":96}}\n        a="/models/Qwen2.5-0.5B-Instruct"\n        b="/data/shared_upload/myc-instance-9455-1119-r1-model"\n        for name,configs in [("dual",[cfg("qwen-0.5b",a,1),cfg("qwen-7b",b,1)])]:\n            app="ride-v01-"+name\n            url="http://127.0.0.1:18671/"+app\n            path=run/(name+".json")\n            path.write_text(json.dumps({"id":app,"endpoint":url,"args":{"llm_configs":configs}}))\n            import shlex\n            cmd=shlex.join([sys.executable,"-u","-m","ride.serve_model",str(path),hashlib.sha256(path.read_bytes()).hexdigest()])\n            spec=dict(id=app,type="ray-serve-llm",endpoint=url,configuration=str(path),configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),model="qwen-0.5b",num_cpus=0,resources={"node:__internal_head__":0.001})\n            job=management.models.start(app,spec,operation_id="start-"+name,expected_job_id=None)["job_id"]\n            print("RIDE_JOB",app,job,flush=True)\n            def live():\n                if api.get_job_status(job).is_terminal():\n                    raise RuntimeError(api.get_job_logs(job)[-1800:])\n                try:\n                    with urllib.request.urlopen(url+"/v1/models",timeout=2) as r: return r.status==200\n                except OSError:return False\n            try:\n                wait(live,900)\n                request=urllib.request.Request("http://127.0.0.1:18675/api/serve/applications/",headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]})\n                detail=json.load(urllib.request.urlopen(request))\n                # Omit runtime environments from published receipts.\n                apps=detail["applications"]\n                actual=next(k for k,v in apps.items() if v["route_prefix"]=="/"+app)\n                dep=next(k for k in apps[actual]["deployments"] if k.startswith("LLMServer"))\n                checks=[["chat","--base-url",url,"--model","qwen-0.5b","--model","qwen-7b"]] if name=="dual" else [["replicas","--dashboard","http://127.0.0.1:18675","--application",actual,"--deployment",dep],["sample","--base-url",url,"--model","qwen-0.5b"]]\n                for check in checks:\n                    subprocess.run([sys.executable,str(root/"verify_v01.py"),*check,"--output",str(run/(check[0]+".json"))],check=True)\n            except Exception as e:\n                print("CHECK_ERROR",name,str(e),flush=True)\n            finally:\n                management.models.stop(app,expected_job_id=job)\n                wait(lambda:api.get_job_status(job).is_terminal(),120)\n                remaining=serve.status().applications\n                for own in list(remaining):\n                    if own.startswith(app+"-"):serve.delete(own)\n                print("REMOVAL",name,api.get_job_status(job),list(serve.status().applications),flush=True)\n    finally:\n        (run/"finished").write_text("1")\n        ray.shutdown()\n\n        if process.poll() is None:\n            os.killpg(process.pid,signal.SIGTERM)\n            process.wait(timeout=45)\n'
run_id='dual-r8'

from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
ray.init(address='auto')
allowed={"10.72.2.73","10.72.1.90"}
nodes=sorted(n["NodeID"] for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"] in allowed and n["Resources"].get("GPU")==1)
import secrets
token=secrets.token_hex(32)
assert len(nodes)==2,nodes
task=ray.remote(num_cpus=4,num_gpus=1,max_retries=0)(run)
tasks=[task.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(driver,'head' if i==0 else 'worker',run_id,token) for i,node in enumerate(nodes)]
print('RESULTS',ray.get(tasks))
