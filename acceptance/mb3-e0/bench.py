"""MB3 paired two-burst sub-study. No decisions are submitted by the load generator."""
import asyncio, hashlib, json, math, os, random, shlex, sys, threading, time
from pathlib import Path
from types import SimpleNamespace
import ray
from ray import serve
from ray.serve.llm import build_openai_app
from ray.job_submission import JobSubmissionClient
from ride.sdk import PeerClient
from instance_controller.serve_actor import writer_name
from instance_controller.serve_demand import Demand,observer_name
from mb3_programs import replay

def exercise(run,wait):
    plan=PLAN
    dashboard="http://127.0.0.1:18675"
    headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]}
    jobs=JobSubmissionClient(dashboard,headers=headers)
    peer=PeerClient(dashboard,token=os.environ["RAY_AUTH_TOKEN"],timeout=10)
    file=run/"effects.jsonl"
    def emit(event,data):
        with file.open("a") as f:f.write(json.dumps(dict(t=time.time(),event=event,data=data))+"\n")
        print("MB3",event,str(data)[:220],flush=True)
    emit("frozen",{"sha":hashlib.sha256(json.dumps(plan,sort_keys=True).encode()).hexdigest(),"plan":plan})
    def trial(label,arm,seed,parameters=None):
        name="ride-"+label
        route="/"+name
        out=run/label
        out.mkdir()
        trace=out/"trace.jsonl"
        trace.write_text(TRACES[str(seed)])
        observer=ray.remote(num_cpus=0)(Demand).options(name=observer_name(route),namespace="ride-instance-mods").remote()
        job=None
        stop=threading.Event()
        samples=[]
        failures=[]
        def sample():
            try:
                while not stop.is_set():
                    dep=peer.get("/api/serve/applications/")["applications"][name]["deployments"][deployment]
                    samples.append(dict(t=time.time(),reserved=2-ray.available_resources().get("GPU",0),target=dep["target_num_replicas"],ready=sum(r["state"]=="RUNNING" for r in dep["replicas"])))
                    stop.wait(.75)
            except Exception as exc:failures.append(str(exc))
        thread=None
        try:
            dc={"num_replicas":2 if arm=="fixed2" else 1}
            if arm=="native":
                target,down=parameters
                dc={"autoscaling_config":dict(min_replicas=1,initial_replicas=1,max_replicas=2,target_ongoing_requests=target,metrics_interval_s=1,look_back_period_s=2,upscale_delay_s=0,downscale_delay_s=down)}
            cfg={"model_loading_config":{"model_id":"qwen","model_source":"/models/Qwen2.5-0.5B-Instruct"},"deployment_config":dc,"engine_kwargs":{"enforce_eager":True,"max_model_len":1024,"distributed_executor_backend":"ray","num_gpu_blocks_override":96}}
            t=time.time()
            serve.run(build_openai_app({"llm_configs":[cfg],"ingress_deployment_config":{"num_replicas":1,"autoscaling_config":None}}),name=name,route_prefix=route,external_scaler_enabled=arm=="ride")
            app=peer.get("/api/serve/applications/")["applications"][name]
            deployment,=[k for k in app["deployments"] if k.startswith("LLMServer:")]
            if arm=="ride":
                options=dict(route=route,interval=1,policy=dict(min_replicas=1,max_replicas=2,target_requests=4,upscale_delay=0,downscale_delay=15))
                command=shlex.join([sys.executable,"-m","instance_controller.serve_actor","--dashboard",dashboard,"--application",name,"--deployment",deployment,"--maximum","2","--request-level-drain","--policy-config",json.dumps(options)])
                job=jobs.submit_job(entrypoint=command,entrypoint_resources={"node:__internal_head__":.001})
                def actor_ready():
                    if jobs.get_job_status(job).is_terminal():raise RuntimeError("writer exited")
                    try:a=ray.get_actor(writer_name(name,deployment),namespace="ride-instance-mods")
                    except ValueError:return False
                    return ray.get(a.status.remote())["ready"]==1
                wait(actor_ready,90)
            emit("start",dict(label=label,arm=arm,seed=seed,parameters=parameters,setup_seconds=time.time()-t))
            thread=threading.Thread(target=sample);thread.start()
            args=SimpleNamespace(trace=trace,tokenizer="/models/Qwen2.5-0.5B-Instruct",frozen_trace_sha256=hashlib.sha256(trace.read_bytes()).hexdigest(),arrival=plan["arrival"],drain=plan["drain"],deadline=plan["deadline"],model="qwen",base_url="http://127.0.0.1:18671"+route,out=out/"client",release_programs=False)
            asyncio.run(replay(args))
            metadata=json.loads((args.out/"run.json").read_text())
            start=metadata["started_unix"]
            end=start+args.arrival+args.drain
            while time.time()<end:time.sleep(min(1,end-time.time()))
            stop.set();thread.join()
            if failures or not samples:raise RuntimeError(str(failures))
            programs=[json.loads(l) for l in (args.out/"programs.jsonl").read_text().splitlines()]
            requests=[json.loads(l) for l in (args.out/"requests.jsonl").read_text().splitlines()]
            def integral():
                return sum(max(0,min(b["t"],end)-max(a["t"],start))*a["reserved"] for a,b in zip(samples,samples[1:]+[dict(t=end)]))
            result=dict(label=label,arm=arm,seed=seed,parameters=parameters,arrivals=len(programs),completed=sum(p["outcome"]=="completed" for p in programs),on_time=sum(p["deadline_met"] for p in programs),gpu_seconds=integral(),p95=sorted(p["terminal_at"]-p["arrived_at"] for p in programs)[math.ceil(.95*len(programs))-1],observation=ray.get(observer.snapshot.remote()),start=start,end=end,trace_sha256=metadata["trace_sha256"])
            if result["observation"]["arrived"]!=len(requests):raise RuntimeError(f"telemetry mismatch: {result['observation']} vs {len(requests)}")
            emit("trial",dict(result=result,programs=programs,requests=requests,samples=samples))
            return result
        finally:
            stop.set()
            if thread:thread.join(15)
            if job:
                emit("writer_log",jobs.get_job_logs(job)[-12000:])
                jobs.stop_job(job)
                wait(lambda:jobs.get_job_status(job).is_terminal(),90)
            if name in serve.status().applications:serve.delete(name)
            ray.kill(observer)
            wait(lambda:ray.available_resources().get("GPU",0)==2,180)
    ranking=[]
    for i,param in enumerate(plan["calibration_grid"]):
        ranking.append(trial("cal"+str(i),"native",plan["calibration_seed"],param))
    best=min(ranking,key=lambda r:(-r["on_time"],r["gpu_seconds"],r["p95"]))
    emit("selected",best)
    for i,arms in enumerate(plan["orders"]):
        for arm in arms:
            trial("r"+str(i)+arm,arm,plan["seeds"][i],best["parameters"] if arm=="native" else None)
