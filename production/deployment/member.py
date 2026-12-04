"""Run one private compatibility Ray member. The model Job and Serve own model replicas."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time

def write_json(path,data):
    tmp=path.with_suffix(".new")
    with tmp.open("x") as f:
        json.dump(data,f,sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


def wait(fn, timeout):
    start=time.monotonic()
    while not fn():
        if time.monotonic()-start>timeout:raise TimeoutError("Lifecycle observation timed out")
        time.sleep(1)


def free_port():
    with socket.socket() as s:
        s.bind(("",0))
        return s.getsockname()[1]


@contextlib.contextmanager
def process_group(command):
    p=subprocess.Popen(command,start_new_session=True)
    try:yield p
    finally:
        if p.poll() is None:
            os.killpg(p.pid,signal.SIGTERM)
            try:p.wait(60)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid,signal.SIGKILL)
                p.wait()


def serve_models(scope, profile):
    import ray, requests
    from http.server import ThreadingHTTPServer
    from urllib.parse import urlsplit
    from ray import serve
    from ray.job_submission import JobSubmissionClient
    from ride.runtime import Runtime
    from ride.server import handler
    from ride.sdk import RideClient
    import secrets
    private=scope/"management.token"
    fd=os.open(private,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w") as f:f.write(secrets.token_hex(32))
    dashboard_key=scope/"qualification-dashboard.token"
    if profile["shape"]=="mixed":
        fd=os.open(dashboard_key,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,"w") as f:f.write(os.environ["RAY_AUTH_TOKEN"])
    http=profile["http_port"]
    dash="http://127.0.0.1:"+str(profile["dashboard_port"])
    mgmt="http://127.0.0.1:"+str(profile["management_port"])
    app=profile["application"]
    endpoint="http://127.0.0.1:"+str(http)+"/"+app
    cfg=dict(workspace=profile["workspace"],state_file=str(scope/"runtime.json"),ray_address=dash,
             deployment="ray",production_writes=True,management_token_file=str(private))
    jobs=JobSubmissionClient(dash,headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]})
    runtime=Runtime(cfg,client=jobs)
    mutation=threading.Lock()
    closing=threading.Event()
    class ManagedHTTP(handler(cfg,runtime)):
        def do_POST(self):
            with mutation:
                path=urlsplit(self.path).path.rstrip("/")
                if (scope/"retire-addon").exists() and path.startswith("/api/v1/controllers/") and path.endswith("/start"):
                    self.send_error(503,"Qualification plugin retirement in progress")
                    return
                if closing.is_set():
                    self.send_error(503,"Scoped release maintenance")
                    return
                return super().do_POST()
    server=ThreadingHTTPServer(("127.0.0.1",profile["management_port"]),ManagedHTTP)
    thread=threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    client=RideClient(mgmt,token=private.read_text(),timeout=10)
    session=requests.Session()
    session.trust_env=False
    model_job=None
    actual=None
    try:
        serve.start(http_options={"host":"127.0.0.1","port":http,"request_timeout_s":None})
        configs=[dict(model_loading_config=dict(model_id=name,model_source=m["directory"]),
                    deployment_config=dict(num_replicas=1,autoscaling_config=None),engine_kwargs=dict(max_model_len=1024,enforce_eager=True,
                    enable_prefix_caching=True,distributed_executor_backend="ray"))
                 for name,m in profile["models"].items()]
        if profile["shape"]=="mixed":
            guarded=next(model for model in configs if model["model_loading_config"]["model_id"]=="qwen-0.5b")
            writer=scope/"kv-writer.token"
            fd=os.open(writer,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            with os.fdopen(fd,"w") as out:out.write(secrets.token_hex(32))
            guarded["server_cls"]="ride_serve_kv.guarded_server.LLMServer"
            guarded["deployment_config"]["ray_actor_options"]={"runtime_env":{"env_vars":{"RIDE_KV_RESET_TOKEN_FILE":str(writer)}}}
        path=scope/"models.json"
        write_json(path,dict(id=app,endpoint=endpoint,external_scaler_enabled=True,
                             args=dict(llm_configs=configs,ingress_deployment_config=dict(num_replicas=1,autoscaling_config=None))))
        spec=dict(type="ray-serve-llm",id=app,endpoint=endpoint,configuration=str(path),
                  configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),model=configs[0]["model_loading_config"]["model_id"],
                  num_cpus=0,resources={"node:__internal_head__":0.001},executor="ray")
        native=profile["shape"]=="native"
        if native:
            import shlex
            model_job="ride-native-"+scope.name
            entry=shlex.join([sys.executable,"-u",str(scope/"qualification/production/deployment/native.py"),str(path)])
            jobs.submit_job(submission_id=model_job,entrypoint=entry,entrypoint_num_cpus=0,
                            entrypoint_resources={"node:__internal_head__":0.001})
        else:
            result=client.models.start(app,spec,operation_id="start-"+scope.name,expected_job_id=None)
            model_job=result["job_id"]
        def ready():
            if native:
                if jobs.get_job_status(model_job).is_terminal():raise RuntimeError("Native Job exited")
                return any(r.status.value=="RUNNING" for r in serve.status().applications.values())
            row=client.models.describe(app)
            if row.get("job_id")!=model_job or row.get("job_status") in ("STOPPED","FAILED","SUCCEEDED"):
                raise RuntimeError("Owned model Job lost")
            return row.get("ready") is True
        wait(ready,600)
        response=session.get(dash+"/api/serve/applications/",headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]},timeout=5)
        response.raise_for_status()
        applications=response.json()["applications"]
        actual,=[n for n,r in applications.items() if r["route_prefix"]=="/"+app]
        deployments=sorted(applications[actual]["deployments"])
        answers={}
        for name in profile["models"]:
            reply=session.post(endpoint+"/v1/chat/completions",json=dict(model=name,temperature=0,max_tokens=8,
                                messages=[dict(role="user",content="Name one planet.")]))
            reply.raise_for_status()
            answer=reply.json()
            if answer["model"]!=name or not answer["choices"][0]["message"]["content"] or not answer["usage"]["completion_tokens"]:
                raise RuntimeError("Model verification failed: "+name)
            answers[name]=answer["usage"]
        workers=[json.loads(f.read_text()) for f in sorted(scope.glob("versions-*.json"))]
        if len(workers)!=4 or any(w["ride-control-plane"]!=profile["core_version"] for w in workers):
            raise RuntimeError("Four reserved members did not attest the pinned Core")
        write_json(scope/"ready.json",dict(deployments=deployments,dashboard=dash,workspace=profile["workspace"],
                   nodes=profile["nodes"],model_job=model_job,workers=workers,releases=profile["core_version"],routing_env=profile["routing_env"],run=scope.name,job=model_job,application=actual,endpoint=endpoint,
                   management=mgmt,versions=profile["wheels"],models=answers,policies=[],time=time.time()))
        sys.path.insert(0,str(scope/"qualification/production/deployment"))
        from check_bridge import reconcile_checks
        while True:
            try:
                reconcile_checks(scope,profile,jobs,actual,write_json)
            except Exception as error:
                print("CHECK_BRIDGE_ERROR",type(error).__name__,flush=True)
            if (scope/"retire-addon").exists() and not (scope/"retire-fenced").exists():
                with mutation:
                    (scope/"retire-fenced").touch()
            if (scope/"remove").exists():
                with mutation:
                    status=client.status()
                    extra=[r["id"] for kind in ("controllers","model_services") for r in status[kind]
                           if r.get("job_status") in ("PENDING","RUNNING") and r.get("job_id")!=model_job]
                    extra.extend(j.submission_id for j in jobs.list_jobs() if j.submission_id
                                 and j.submission_id!=model_job and not j.status.is_terminal())
                    pending=[p.stem for p in (scope/"checks").glob("*.request") if not p.with_suffix(".json").exists()]
                    if not extra and not pending and set(serve.status().applications)=={actual}:
                        closing.set()
                        break
                    (scope/"remove").unlink()
                    write_json(scope/"maintenance-rejected.json",dict(time=time.time(),extra=extra,pending=pending))

            if (scope/"finished").exists():raise RuntimeError("Another reserved member exited")
            if jobs.get_job_status(model_job).is_terminal():raise RuntimeError("Model Job exited")
            time.sleep(2)
    finally:
        try:
            if model_job:
                if profile["shape"]=="native":
                    jobs.stop_job(model_job)
                else:
                    runtime.stop_instance("model_services",app,expected_job_id=model_job)
                wait(lambda:jobs.get_job_status(model_job).is_terminal(),120)
                if actual and actual in serve.status().applications:serve.delete(actual)
                wait(lambda:not serve.status().applications and ray.available_resources().get("GPU",0)==4,120)
                write_json(scope/"removed.json",dict(run=scope.name,job=model_job,application=actual,
                           status=str(jobs.get_job_status(model_job)),apps=[],gpu=ray.available_resources()["GPU"],time=time.time()))
        finally:
            server.shutdown()
            server.server_close()
            runtime.close()
            private.unlink(missing_ok=True)
            dashboard_key.unlink(missing_ok=True)
            (scope/"kv-writer.token").unlink(missing_ok=True)


def main(role,scope,profile):
    import ray
    import importlib.metadata as md
    if md.version("ride-control-plane")!=profile["core_version"]:
        raise ValueError("Loaded Core version differs from lock")
    version_path=scope/("versions-"+socket.gethostname()+".json")
    write_json(version_path,{n:md.version(n) for n in ("ray","vllm","ride-control-plane","ride-instance-controller","ride-serve-kv-mod","vllm-hust-thunderagent-controller")})
    if ray.__version__!=profile["ray"]:raise RuntimeError("Pinned private Ray version unavailable")
    args=[sys.executable,"-m","ray.scripts.scripts","start","--block","--num-cpus=4","--num-gpus=1",
          "--object-store-memory=134217728","--min-worker-port=30800","--max-worker-port=30999"]
    args += [key+"="+str(free_port()) for key in ["--ray-client-server-port","--dashboard-agent-grpc-port",
              "--dashboard-agent-listen-port","--metrics-export-port"]]
    if role=="worker":
        wait(lambda:(scope/"head.json").is_file() or (scope/"finished").exists(),150)
        if (scope/"finished").exists():return
        with process_group(args+["--address="+json.loads((scope/"head.json").read_text())]) as p:
            while p.poll() is None and not (scope/"finished").exists():time.sleep(1)
            if p.poll() is not None:raise RuntimeError("Reserved worker terminated")
        return
    port=free_port()
    address=profile["head"]+":"+str(port)
    with process_group(args+["--head","--node-ip-address="+profile["head"],"--port="+str(port),
                       "--dashboard-host=127.0.0.1","--dashboard-port="+str(profile["dashboard_port"]),
                       "--temp-dir="+os.environ["TMPDIR"]+"/r"]) as p:
        try:
            def up():
                if p.poll() is not None:raise RuntimeError("Private head terminated")
                with socket.socket() as s:return s.connect_ex(("127.0.0.1",profile["dashboard_port"]))==0
            wait(up,90)
            ray.init(address=address)
            write_json(scope/"head.json",address)
            wait(lambda:ray.cluster_resources().get("GPU")==4,180)
            serve_models(scope,profile)
        finally:
            (scope/"finished").touch()
            ray.shutdown()


if __name__=="__main__":
    main(sys.argv[1],Path(sys.argv[2]),json.loads(Path(sys.argv[3]).read_text()))
