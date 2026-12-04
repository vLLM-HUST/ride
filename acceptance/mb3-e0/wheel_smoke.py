"""Exercise installed distribution entry points, exact-job stop and actor failure."""
def exercise_wheel(run, management, jobs, wait):
    import hashlib, json, os, time
    import requests, ray
    from ray import serve
    from ride.sdk import PeerClient
    from instance_controller.serve_actor import writer_name
    def emit(event, data):
        with (run/"effects.jsonl").open("a") as f:
            print(json.dumps(dict(t=time.time(),event=event,data=data)),file=f)
        print("WHEEL",event,flush=True)
    app="ride-v01-"+run.name
    url="http://127.0.0.1:18671/"+app
    dashboard="http://127.0.0.1:18675"
    peer=PeerClient(dashboard,token=os.environ["RAY_AUTH_TOKEN"])
    def bind(kind, config, **kwargs):
        path=run/(config["id"]+"-"+kind+".json")
        path.write_text(json.dumps(config))
        return dict(id=config["id"],endpoint=config["endpoint"],type=kind,configuration=str(path),
                    configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),num_cpus=0,
                    resources={"node:__internal_head__":.001},**kwargs)
    def ready(client,name,job):
        def check():
            if jobs.get_job_status(job).is_terminal():
                raise RuntimeError(jobs.get_job_logs(job)[-2500:])
            return client.describe(name).get("ready")
        wait(check,300)
    fixed={"num_replicas":1,"autoscaling_config":None}
    model={"model_loading_config":{"model_id":"qwen","model_source":"/models/Qwen2.5-0.5B-Instruct"},
           "deployment_config":fixed,"engine_kwargs":{"enforce_eager":True,"max_model_len":1024,"distributed_executor_backend":"ray","num_gpu_blocks_override":96}}
    spec=bind("ray-serve-llm",dict(id=app,endpoint=url,external_scaler_enabled=True,args=dict(llm_configs=[model],ingress_deployment_config=fixed)),model="qwen")
    model_job=management.models.start(app,spec,operation_id="model",expected_job_id=None)["job_id"]
    def reply():
        r=requests.post(url+"/v1/chat/completions",json=dict(model="qwen",messages=[dict(role="user",content="Name a planet.")],max_tokens=16))
        r.raise_for_status()
        data=r.json()
        assert data["usage"]["completion_tokens"]>0 and data["choices"][0]["message"]["content"]
        return data["usage"]
    cid="instance-"+run.name
    jid=None
    try:
        ready(management.models,app,model_job)
        from ride.sdk.serve_capacity import ServeCapacity
        actual,dep=ServeCapacity.discover(dashboard,"/"+app,token=os.environ["RAY_AUTH_TOKEN"])
        def replica():
            d=peer.get("/api/serve/applications/")["applications"][actual]["deployments"][dep]
            return [r["replica_id"] for r in d["replicas"] if r["state"]=="RUNNING"]
        wait(lambda:len(replica())==1,45)
        ids=replica()
        emit("model",dict(application=actual,deployment=dep,replicas=ids,job=model_job,usage=reply()))
        config=dict(schema="ride.controller/v1",role="serve-instance",id=cid,endpoint=dashboard,state_file=str(run/"mod-state.json"),application=actual,deployment=dep,maximum=1)
        spec=bind("instance-serve-scaling",config,executor="ray")
        for action in ["kill","stop"]:
            jid=management.controllers.start(cid,spec,operation_id=action,expected_job_id=jid)["job_id"]
            ready(management.controllers,cid,jid)
            a=ray.get_actor(writer_name(actual,dep),namespace="ride-instance-mods")
            state=ray.get(a.status.remote())
            assert state["binding"]==spec["configuration_sha256"]
            if action=="kill":
                competitor=cid+"-second"
                other=bind("instance-serve-scaling",dict(config,id=competitor),executor="ray")
                duplicate=management.controllers.start(competitor,other,operation_id="duplicate-writer",expected_job_id=None)["job_id"]
                wait(lambda:jobs.get_job_status(duplicate).is_terminal(),60)
                error=jobs.get_job_logs(duplicate)
                state=ray.get(a.status.remote())
                assert str(jobs.get_job_status(duplicate))=="FAILED" and "already" in error.lower(),error[-500:]
                assert state["binding"]==spec["configuration_sha256"] and state["target"]==1
                emit("duplicate_rejected",dict(job=duplicate,surviving_job=jid,reason=[line[-400:] for line in error.splitlines() if "already" in line.lower()][-2:],target=state["target"]))
                ray.kill(a,no_restart=True)
            else:management.controllers.stop(cid,expected_job_id=jid)
            wait(lambda:jobs.get_job_status(jid).is_terminal(),90)
            terminal=str(jobs.get_job_status(jid))
            assert terminal==("FAILED" if action=="kill" else "STOPPED"),terminal
            observed=replica()
            emit(action+'-state',dict(expected=ids,observed=observed,terminal=terminal))
            assert observed==ids,(ids,observed)
            emit(action,dict(job=jid,terminal=terminal,binding=state["binding"],model_job=str(jobs.get_job_status(model_job)),replicas=ids,usage=reply()))
    finally:
        if jid and not jobs.get_job_status(jid).is_terminal():management.controllers.stop(cid,expected_job_id=jid)
        management.models.stop(app,expected_job_id=model_job)
        wait(lambda:jobs.get_job_status(model_job).is_terminal(),90)
        for k in serve.status().applications:
            if k.startswith(app+"-"):serve.delete(k)
        emit("cleanup",list(serve.status().applications))
