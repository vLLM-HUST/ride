"""Run inside the isolated Ray 2.60 interpreter on each reserved worker."""
import json, os, signal, subprocess, sys, time
from pathlib import Path
import ray
from ray import serve
root=Path("/data/shared_upload/myc-ride-v01-4010838d")
run=root/os.environ["RIDE_RUN"]
run.mkdir(exist_ok=True)
assert ray.__version__=="2.60.0"
def wait(predicate,seconds):
    end=time.monotonic()+seconds
    while not predicate():
        if time.monotonic()>end: raise TimeoutError("Cluster operation timed out")
        time.sleep(1)
import socket
def free_port():
    with socket.socket() as sock:
        sock.bind(("",0))
        return sock.getsockname()[1]
common=["--num-cpus=4","--num-gpus=1","--object-store-memory=134217728","--min-worker-port=30800","--max-worker-port=30999"]+[option+"="+str(free_port()) for option in ["--ray-client-server-port","--dashboard-agent-grpc-port","--dashboard-agent-listen-port","--metrics-export-port"]]
if os.environ["RIDE_ROLE"]=="worker":
    wait(lambda:(run/"head").exists() or (run/"finished").exists(),240)
    if (run/"finished").exists(): sys.exit()
    cmd=[sys.executable,"-m","ray.scripts.scripts","start","--block","--address="+(run/"head").read_text()]+common
    process=subprocess.Popen(cmd,start_new_session=True)
    try:
        wait(lambda:(run/"finished").exists() or process.poll() is not None,5400)
        if process.poll() is not None: raise RuntimeError(f"worker exited {process.returncode}")
    finally:
        if process.poll() is None:
            os.killpg(process.pid,signal.SIGTERM)
            process.wait(timeout=45)
else:
    ip=socket.gethostbyname(socket.gethostname())
    gcs=free_port()
    address=f"{ip}:{gcs}"
    cmd=[sys.executable,"-m","ray.scripts.scripts","start","--head","--block","--node-ip-address="+ip,"--port="+str(gcs),"--dashboard-host=127.0.0.1","--dashboard-port=18675","--temp-dir="+os.environ["TMPDIR"]+"/r"]+common
    process=subprocess.Popen(cmd,start_new_session=True)
    try:
        def ready():
            if process.poll() is not None:raise RuntimeError("Dedicated head exited")
            with socket.socket() as sock:return sock.connect_ex(("127.0.0.1",18675))==0
        wait(ready,90)
        info=ray.init(address=address)
        (run/"head.tmp").write_text(address)
        (run/"head.tmp").replace(run/"head")
        wait(lambda:ray.cluster_resources().get("GPU")==2,180)
        print("INNER_RESOURCE",json.dumps(ray.cluster_resources()),flush=True)
        serve.start(http_options={"host":"127.0.0.1","port":18671,"request_timeout_s":None})
        import urllib.request,hashlib
        from ray.job_submission import JobSubmissionClient
        api=JobSubmissionClient("http://127.0.0.1:18675")
        from ride.runtime import Runtime
        from ride.server import handler
        from ride.sdk import RideClient
        from http.server import ThreadingHTTPServer
        import threading
        class DiagnosticJobs(JobSubmissionClient):
            def submit_job(self,**kwargs):
                try:return super().submit_job(**kwargs)
                except Exception as error:
                    print("SUBMIT_ERROR",type(error).__name__,str(error).replace(os.environ["RAY_AUTH_TOKEN"],"[redacted]")[:2400],flush=True)
                    raise
        runtime=Runtime({"workspace":"myc-ride-v01-four","state_file":str(run/"state.json"),"ray_address":"http://127.0.0.1:18675"},client=DiagnosticJobs("http://127.0.0.1:18675",headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]}))
        server=ThreadingHTTPServer(("127.0.0.1",18676),handler({},runtime))
        threading.Thread(target=server.serve_forever,daemon=True).start()
        management=RideClient("http://127.0.0.1:18676",timeout=15)
        def cfg(model,path,count):
            return {"model_loading_config":{"model_id":model,"model_source":path},"deployment_config":{"num_replicas":count},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"num_gpu_blocks_override":96}}
        a="/models/Qwen2.5-0.5B-Instruct"
        b="/data/shared_upload/myc-instance-9455-1119-r1-model"
        for name,configs in [("dual",[cfg("qwen-0.5b",a,1),cfg("qwen-7b",b,1)])]:
            app="ride-v01-"+name
            url="http://127.0.0.1:18671/"+app
            path=run/(name+".json")
            path.write_text(json.dumps({"id":app,"endpoint":url,"args":{"llm_configs":configs}}))
            import shlex
            cmd=shlex.join([sys.executable,"-u","-m","ride.serve_model",str(path),hashlib.sha256(path.read_bytes()).hexdigest()])
            spec=dict(id=app,type="ray-serve-llm",endpoint=url,configuration=str(path),configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),model="qwen-0.5b",num_cpus=0,resources={"node:__internal_head__":0.001})
            job=management.models.start(app,spec,operation_id="start-"+name,expected_job_id=None)["job_id"]
            print("RIDE_JOB",app,job,flush=True)
            def live():
                if api.get_job_status(job).is_terminal():
                    raise RuntimeError(api.get_job_logs(job)[-1800:])
                try:
                    with urllib.request.urlopen(url+"/v1/models",timeout=2) as r: return r.status==200
                except OSError:return False
            try:
                wait(live,900)
                request=urllib.request.Request("http://127.0.0.1:18675/api/serve/applications/",headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]})
                detail=json.load(urllib.request.urlopen(request))
                # Omit runtime environments from published receipts.
                apps=detail["applications"]
                actual=next(k for k,v in apps.items() if v["route_prefix"]=="/"+app)
                dep=next(k for k in apps[actual]["deployments"] if k.startswith("LLMServer"))
                checks=[["chat","--base-url",url,"--model","qwen-0.5b","--model","qwen-7b"]] if name=="dual" else [["replicas","--dashboard","http://127.0.0.1:18675","--application",actual,"--deployment",dep],["sample","--base-url",url,"--model","qwen-0.5b"]]
                for check in checks:
                    subprocess.run([sys.executable,str(root/"verify_v01.py"),*check,"--output",str(run/(check[0]+".json"))],check=True)
            except Exception as e:
                print("CHECK_ERROR",name,str(e),flush=True)
            finally:
                management.models.stop(app,expected_job_id=job)
                wait(lambda:api.get_job_status(job).is_terminal(),120)
                remaining=serve.status().applications
                for own in list(remaining):
                    if own.startswith(app+"-"):serve.delete(own)
                print("REMOVAL",name,api.get_job_status(job),list(serve.status().applications),flush=True)
    finally:
        (run/"finished").write_text("1")
        ray.shutdown()

        if process.poll() is None:
            os.killpg(process.pid,signal.SIGTERM)
            process.wait(timeout=45)
