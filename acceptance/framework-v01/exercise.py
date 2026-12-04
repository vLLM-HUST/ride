"""Single runtime, single Serve application, three independent controller Jobs."""
def framework(run,management,jobs,wait,serve_only=False):
    import concurrent.futures,hashlib,json,os,secrets,threading,time
    from pathlib import Path
    import ray,requests
    from ray import serve
    from ride.sdk import StateClient,PeerClient,make_action
    from ride.sdk.serve_capacity import ServeCapacity
    from instance_controller.serve_actor import writer_name
    from ride_serve_kv import name as kv_name,NAMESPACE
    from prometheus_client.parser import text_string_to_metric_families
    app="ride-v01-"+run.name
    modelurl="http://127.0.0.1:18671/"+app
    manage="http://127.0.0.1:18676"
    dashboard="http://127.0.0.1:18675"
    requesturl="http://127.0.0.1:18701"
    auth=os.environ["RAY_AUTH_TOKEN"]
    head={"node:__internal_head__":.001}
    held=[];lock=threading.Lock()
    rid,kid,iid=[run.name+"-"+s for s in ("request","kv","instance")]
    def emit(event,**data):
        with lock,(run/"events.jsonl").open("a") as f:
            print(json.dumps(dict(event=event,unix=time.time(),app=app,**data)),file=f)
        print("FRAMEWORK",event,flush=True)
    def credential(label):
        path=Path(os.environ["TMPDIR"])/label
        with path.open("x") as f:os.fchmod(f.fileno(),0o600);f.write(secrets.token_hex(32))
        return path
    writer=credential("fw-write");reader=credential("fw-read")
    specs={};ids={}
    def start(client,name,kind,config,**extra):
        path=run/(name+".json")
        path.write_text(json.dumps(config))
        spec=dict(id=name,type=kind,endpoint=config["endpoint"],configuration=str(path),
                  configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),num_cpus=0,resources=head,executor="ray",**extra)
        specs[name]=(client,kind,config,extra)
        job=client.start(name,spec,operation_id="start-"+name+"-"+str(len(held)),expected_job_id=ids.get(name))["job_id"]
        ids[name]=job;held.append((client,name,job))
        def ready():
            if jobs.get_job_status(job).is_terminal():raise RuntimeError(jobs.get_job_logs(job)[-2400:])
            return client.describe(name)["ready"]
        wait(ready,360)
        emit("ready",resource=name,job=job,observed=client.describe(name))
        return job
    def chat(url,identifier,text="Name a planet.",program=None,budget=16,history=None):
        body=dict(model="qwen",messages=history or [dict(role="user",content=text)],temperature=0,max_tokens=budget,ignore_eos=True)
        if program:body["program_id"]=program
        t=time.time()
        res=requests.post(url+"/v1/chat/completions",headers={"X-Request-ID":identifier},json=body)
        res.raise_for_status();data=res.json()
        assert data["usage"]["completion_tokens"]>0
        emit("chat",request=identifier,program=program,start=t,end=time.time(),usage=data["usage"],endpoint=url)
        return data["choices"][0]["message"]["content"]
    def metrics():
        res=requests.get(modelurl+"/metrics");res.raise_for_status()
        names={"vllm:prefix_cache_queries_total","vllm:prefix_cache_hits_total"}
        sums={}
        for fam in text_string_to_metric_families(res.text):
            for s in fam.samples:
                if s.name in names:sums[s.name]=sums.get(s.name,0)+s.value
        return sums
    def prefix(i):
        before=metrics()
        chat(modelurl,"cache-"+str(i),text=(" copper forest horizon"*110)+run.name,budget=4)
        def changed():return metrics().get("vllm:prefix_cache_queries_total",0)>before.get("vllm:prefix_cache_queries_total",0)
        wait(changed,35)
        after=metrics()
        hits=after.get("vllm:prefix_cache_hits_total",0)-before.get("vllm:prefix_cache_hits_total",0)
        emit("cache_sample",index=i,before=before,after=after,hits=hits)
        return hits
    def release(pid):
        r=requests.post(requesturl+"/programs/release",json={"program_id":pid});r.raise_for_status()
    try:
        cfg=dict(model_loading_config=dict(model_id="qwen",model_source="/models/Qwen2.5-0.5B-Instruct"),deployment_config=dict(num_replicas=1),engine_kwargs=dict(enforce_eager=True,enable_prefix_caching=True,disable_log_stats=False,max_model_len=1024,num_gpu_blocks_override=96,distributed_executor_backend="ray"),log_engine_metrics=False)
        mj=start(management.models,app,"ray-serve-llm",dict(id=app,endpoint=modelurl,external_scaler_enabled=True,model_ids=["qwen"],application_provider=dict(provider="request-throttling-model",options=cfg)),model="qwen")
        actual,dep=ServeCapacity.discover(dashboard,"/"+app,token=auth)
        adapter=ServeCapacity(dashboard,actual,dep,token=auth)
        def base(id,role,endpoint):return dict(schema="ride.controller/v1",id=id,role=role,endpoint=endpoint,state_file=str(run/(id+".sqlite")))
        start(management.controllers,rid,"request-throttling-managed",dict(base(rid,"requests",requesturl),ride_endpoint=manage,control_token_file=str(writer),observer_token_file=str(reader),scheduler_interval_seconds=1,metrics_interval_seconds=1,model_services={app:{"endpoint":modelurl}}))
        kc=dict(base(kid,"serve-kv",dashboard),application=actual,deployment=dep,token_file=str(writer),writer="framework-runner")
        start(management.controllers,kid,"serve-kv",kc)
        ic=dict(base(iid,"serve-instance",dashboard),application=actual,deployment=dep,maximum=4,request_level_drain=True,writer="framework-runner",token_file=str(writer))
        start(management.controllers,iid,"instance-serve-scaling",ic)
        emit("identity",jobs=ids.copy(),application=actual,deployment=dep,cluster=ray.get_runtime_context().gcs_address,management=manage,nodes=[(n["NodeID"],n["NodeManagerAddress"]) for n in ray.nodes() if n["Alive"]])
        state=StateClient(PeerClient(requesturl,token=writer.read_text()))
        if serve_only:
            snapshot=state.observe_instance(app)
            action=make_action(snapshot,"activate",dict(replica=app,job_id=mj,endpoint=modelurl),
                               operation_id="service-activate",actor_id="framework-runner")
            receipt=PeerClient(requesturl,token=writer.read_text()).post("/control/action",action)
            emit("serving",endpoint=requesturl,receipt=receipt,readback=state.observe_instance(app))
            while not (run/"remove").exists():
                time.sleep(2)
            return
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            pid="first-program"
            future=pool.submit(chat,requesturl,"held-0","Name a planet.",pid)
            wait(lambda:requests.get(requesturl+"/status").json()["waiting_requests"]>0,30)
            snap=state.observe_instance(app)
            emit("queued",snapshot=snap)
            action=make_action(snap,"activate",dict(replica=app,job_id=mj,endpoint=modelurl),operation_id="activate-first",actor_id="framework-runner")
            receipt=PeerClient(requesturl,token=writer.read_text()).post("/control/action",action)
            emit("admission",receipt=receipt,readback=state.observe_instance(app))
            future.result();release(pid)
        a=ray.get_actor(kv_name(kc),namespace=NAMESPACE)
        prefix(0);warm=prefix(1);assert warm>=128,warm
        snap=ray.get(a.observe.remote())
        reset=make_action(snap,"reset_prefix_cache",{},operation_id="reset-once",actor_id="framework-runner")
        receipt=ray.get(a.apply.remote(reset,writer.read_text()))
        assert ray.get(a.apply.remote(reset,writer.read_text()))==receipt
        emit("reset",receipt=receipt,readback=ray.get(a.observe.remote()))
        cold=prefix(2);rewarm=prefix(3)
        assert cold<warm/4 and rewarm>=128,(warm,cold,rewarm)
        def capacity(target):
            actor=ray.get_actor(writer_name(actual,dep),namespace="ride-instance-mods")
            snapshot=ray.get(actor.observe.remote())
            intent=make_action(snapshot,"set_capacity",{"target":target},operation_id="capacity-"+str(target),actor_id="framework-runner")
            receipt=ray.get(actor.apply.remote(intent,writer.read_text()))
            assert ray.get(actor.apply.remote(intent,writer.read_text()))==receipt
            wait(lambda:adapter.observe()["ready"]==target and len(adapter.observe()["replicas"])==target,360)
            emit("capacity",receipt=receipt,readback=adapter.observe(),available=ray.available_resources().get("GPU",0))
        capacity(2);capacity(4)
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda n:chat(modelurl,"four-"+str(n),budget=96),range(32)))
        # Distinct clients address their normal local Serve proxy. No client selects a model replica.
        @ray.remote(num_cpus=0)
        def proxy_client(base, prefix):
            import requests,time,ray
            from pathlib import Path
            from ray._private.worker import _global_node
            session=requests.Session();session.trust_env=False
            res=[]
            for i in range(4):
                rid=f"edge-{prefix}-{i}"
                t=time.time()
                reply=session.post(base+"/v1/chat/completions",headers={"X-Request-ID":rid},
                    json={"model":"qwen","messages":[{"role":"user","content":"Briefly describe a tree."}],"max_tokens":24,"temperature":0})
                reply.raise_for_status()
                res.append(dict(request=rid,start=t,end=time.time(),usage=reply.json()["usage"]))
            return {"node":ray.get_runtime_context().get_node_id(),"responses":res}
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        nodes=[n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU")]
        distributed=ray.get([proxy_client.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote(modelurl,i) for i,n in enumerate(nodes)])
        @ray.remote(num_cpus=0)
        def access_lines(pid,application):
            import ray
            from pathlib import Path
            from ray._private.worker import _global_node
            folder=Path(_global_node.get_session_dir_path())/"logs"
            paths=list(folder.glob("serve/**/*"+application+"*"))
            paths.extend(folder.glob("worker-*-"+str(pid)+".err"))
            paths.extend(folder.glob("worker-*-"+str(pid)+".out"))
            lines={line for path in paths if path.is_file() for line in path.read_text(errors="replace").splitlines()
                   if application+"_LLMServer:qwen " in line and (" edge-" in line or " four-" in line) and " -- POST " in line}
            return {"node":ray.get_runtime_context().get_node_id(),"logs":sorted(lines)}
        pids={r["node_id"]:r["pid"] for r in adapter.observe()["replicas"]}
        logs=ray.get([access_lines.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote(pids[n],actual) for n in nodes])
        emit("distribution",clients=distributed,servers=logs)
        capacity(1)
        for name in (kid,iid,rid):
            client,kind,config,extra=specs[name]
            job=ids[name]
            if name==kid:
                ray.kill(a,no_restart=True)
            else:client.stop(name,expected_job_id=job)
            wait(lambda:jobs.get_job_status(job).is_terminal(),60)
            emit("mod_exit",resource=name,status=str(jobs.get_job_status(job)))
            chat(modelurl,"after-"+name)
            start(client,name,kind,config,**extra)
        started=time.monotonic();step=0
        while True:
            if (run/"remove").exists():raise RuntimeError("Operator requested scoped removal")
            checks={k:management.controllers.describe(k)["ready"] for k in (rid,kid,iid)}
            assert all(checks.values()),checks
            pid="soak-"+str(step)
            history=[]
            for turn in range(3):
                history.append(dict(role="user",content=["Name a planet.","Give one fact about it.","Summarize in five words."][turn]))
                text=chat(requesturl,f"{pid}-{turn}",program=pid,history=history)
                history.append(dict(role="assistant",content=text))
                if turn<2:time.sleep(1)
            release(pid)
            emit("soak",step=step,elapsed=time.monotonic()-started,jobs=ids.copy(),checks=checks,ready=adapter.observe()["ready"])
            if time.monotonic()-started>=3600:break
            step+=1;time.sleep(45)
    except BaseException as exc:
        emit("failure",error=repr(exc)[:1200]);raise
    finally:
        for client,name,job in reversed(held):
            if not jobs.get_job_status(job).is_terminal():client.stop(name,expected_job_id=job)
            wait(lambda:jobs.get_job_status(job).is_terminal(),90)
        for key in list(serve.status().applications):
            if key.startswith(app+"-"):serve.delete(key)
        emit("removed",apps=list(serve.status().applications),available=ray.available_resources().get("GPU",0))
