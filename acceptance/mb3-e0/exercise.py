"""Live acceptance in the pinned inner 2.60 session."""
import concurrent.futures, hashlib, inspect, json, os, shlex, subprocess, sys, threading, time
from pathlib import Path
import httpx
import ray
from ray import serve
from ray.job_submission import JobSubmissionClient
from ray.serve.llm import build_openai_app
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
from ride.sdk import PeerClient
from ride.sdk.serve_capacity import ServeCapacity
from instance_controller.serve_actor import writer_name


def exercise(run,wait):
    app="ride-mb3-"+run.name
    model="e0-qwen"
    dashboard="http://127.0.0.1:18675"
    inference="http://127.0.0.1:18671/"+app
    token=os.environ["RAY_AUTH_TOKEN"]
    peer=PeerClient(dashboard,token=token,timeout=10)
    jobs=JobSubmissionClient(dashboard,headers={"Authorization":"Bearer "+token})
    def record(event,data):
        with (run/"effects.jsonl").open("a") as f:f.write(json.dumps(dict(t=time.time(),event=event,data=data))+"\n")
        print("E0",event,str(data)[:200],flush=True)
    from ray.serve.schema import ServeApplicationSchema, ScaleDeploymentRequest
    from ray.serve.config import AutoscalingConfig
    from ray.dashboard.modules.serve import serve_head
    record("installation",dict(ray=ray.__version__,commit=ray.__commit__,endpoint=inspect.getsourcefile(serve_head),source_sha=hashlib.sha256(Path(inspect.getsourcefile(serve_head)).read_bytes()).hexdigest(),custom="policy" in AutoscalingConfig.model_fields,app_policy="autoscaling_policy" in ServeApplicationSchema.model_fields,scale=list(ScaleDeploymentRequest.model_fields)))
    try:
        ServeApplicationSchema(import_path="module.app",external_scaler_enabled=True,deployments=[dict(name="llm",num_replicas="auto")])
    except ValueError as exc:record("conflict",str(exc))
    else:raise AssertionError("conflict accepted")
    cfg={"model_loading_config":{"model_id":model,"model_source":"/models/Qwen2.5-0.5B-Instruct"},"deployment_config":{"num_replicas":1,"graceful_shutdown_timeout_s":120},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024}}
    jobs_owned=[]
    workers=[n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU")]
    @ray.remote(num_cpus=0)
    def inventory():
        from ray._private.worker import _global_node
        session=Path(_global_node.get_session_dir_path())
        logs=[]
        for p in (session/"logs/serve").glob("*"):
            if p.is_file() and "LLMServer" in p.name:
                logs.extend(l for l in p.read_text(errors="replace").splitlines() if "e0-stream-" in l and "CALL chat OK" in l)
        cmd=["nvidia-smi","--query-gpu=uuid,memory.used","--format=csv,noheader,nounits"]
        return dict(node=ray.get_runtime_context().get_node_id(),gpu=subprocess.check_output(cmd,text=True).strip(),calls=logs)
    def devices():
        return dict(available_gpu=ray.available_resources().get("GPU",0),nodes=ray.get([inventory.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote() for n in workers]))
    def generate(idx,started,budget):
        rid=f"e0-stream-{idx}"
        chunks=[]
        body=dict(model=model,messages=[dict(role="user",content="Count in sequence.")],stream=True,stream_options={"include_usage":True},ignore_eos=True,max_tokens=budget)
        with httpx.Client(timeout=None,trust_env=False) as client, client.stream("POST",inference+"/v1/chat/completions",json=body,headers={"x-request-id":rid}) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if line.startswith("data:"):
                    value=line[5:].strip()
                    if value=="[DONE]":break
                    event=json.loads(value)
                    if any(c["delta"].get("content") for c in event["choices"]):
                        if not chunks:started.set()
                        chunks.append(value)
                    if event.get("usage"):usage=event["usage"]
            else:raise ValueError("incomplete stream")
        assert chunks and usage["completion_tokens"]==budget
        return dict(request=rid,usage=usage,end=time.time())
    try:
        baseline=devices()
        record("before",baseline)
        application=build_openai_app({"llm_configs":[cfg],"ingress_deployment_config":{"num_replicas":1,"autoscaling_config":None}})
        serve.run(application,name=app,route_prefix="/"+app,external_scaler_enabled=True)
        apps=peer.get("/api/serve/applications/")["applications"]
        actual=next(k for k,v in apps.items() if v["route_prefix"]=="/"+app)
        dep,=[k for k in apps[actual]["deployments"] if k.startswith("LLMServer:")]
        adapter=ServeCapacity(dashboard,actual,dep,token=token)
        record("initial",adapter.observe())
        actorname=writer_name(actual,dep)
        command=shlex.join([sys.executable,"-m","instance_controller.serve_actor","--dashboard",dashboard,"--application",actual,"--deployment",dep,"--maximum","2","--request-level-drain"])
        job=jobs.submit_job(entrypoint=command,entrypoint_resources={"node:__internal_head__":.001})
        jobs_owned.append(job)
        def find_actor():
            if jobs.get_job_status(job).is_terminal():raise RuntimeError(jobs.get_job_logs(job)[-1500:])
            try:return ray.get_actor(actorname,namespace="ride-instance-mods")
            except ValueError:return None
        wait(find_actor,90)
        actor=find_actor()
        record("writer",dict(job=job,actor=actorname))
        record("up",ray.get(actor.set_target.remote("up",1,2)))
        def settled(n):
            s=adapter.observe()
            return s["target"]==s["ready"]==len(s["replicas"])==n
        wait(lambda:settled(2),600)
        record("two",adapter.observe())
        record("two_gpu",devices())
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            starts=[threading.Event() for _ in range(8)]
            futures=[pool.submit(generate,i,e,512) for i,e in enumerate(starts)]
            assert all(e.wait(120) for e in starts)
            record("down",ray.get(actor.set_target.remote("down",2,1)))
            record("streams",[f.result() for f in futures])
        wait(lambda:settled(1) and ray.available_resources().get("GPU",0)>=1,240)
        record("one",adapter.observe())
        record("released",devices())
        survivor=adapter.observe()["replicas"][0]["node_id"]
        floor={n["node"]:int(n["gpu"].split(",")[-1]) for n in baseline["nodes"]}
        def freed():
            sample=devices()
            victim,=[n for n in sample["nodes"] if n["node"]!=survivor]
            record("gpu_release_sample",sample)
            return int(victim["gpu"].split(",")[-1]) <= floor[victim["node"]]+64
        wait(freed,120)
        jobs.stop_job(job)
        wait(lambda:jobs.get_job_status(job).is_terminal(),100)
        def gone():
            try:ray.get_actor(actorname,namespace="ride-instance-mods")
            except ValueError:return True
            return False
        wait(gone,60)
        record("stopped",dict(job=job,status=jobs.get_job_status(job)))
        record("after_exit",generate(999,threading.Event(),16))
    finally:
        for j in jobs_owned:
            if not jobs.get_job_status(j).is_terminal():jobs.stop_job(j)
        if app in serve.status().applications:serve.delete(app)
        record("cleanup",list(serve.status().applications))
