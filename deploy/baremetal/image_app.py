"""Application-layer commands inside the head's immutable engine environment."""
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import secrets
import sys
import time
import uuid
from urllib.request import Request,urlopen

import ray
from ray import serve
from ray.job_submission import JobSubmissionClient
from ride.deployment import Deployment
from ride.sdk import RideClient, make_action
from ride.sdk.serve_capacity import ServeCapacity
from instance_controller.serve_actor import writer_name

from baremetal import digest,encoded,read,write


def wait(readback, deadline=600):
    end=time.monotonic()+deadline
    while True:
        value=readback()
        if value:return value
        if time.monotonic()>end:raise TimeoutError("Readback deadline: "+readback.__name__)
        time.sleep(2)


def main():
    action,root_arg,*params=sys.argv[1:]
    root=Path(root_arg)
    c=read(root/"cluster.json")
    state=root/"state"
    state.mkdir(exist_ok=True)
    head=c["nodes"][0]["ip"]
    ports=c["ports"]
    name="ride-v01-"+c["id"]
    dashboard="http://127.0.0.1:"+str(ports["dashboard"])
    management="http://127.0.0.1:"+str(ports["management"])
    endpoint=f"http://{head}:{ports['serve']}/{name}"
    ray.init(address=f"{head}:{ports['gcs']}",namespace=c["id"],ignore_reinit_error=True)
    token=(root/"ray.token").read_text().strip()
    jobs=JobSubmissionClient(dashboard)
    def nodes():
        actual={r["NodeManagerAddress"]:r for r in ray.nodes() if r["Alive"]}
        desired={n["ip"]:n["devices"] for n in c["nodes"]}
        if set(actual)!=set(desired) or any(actual[ip]["Resources"].get("GPU")!=v for ip,v in desired.items()):return None
        return {ip:{"node_id":r["NodeID"],"gpu":r["Resources"]["GPU"]} for ip,r in actual.items()}
    if action=="nodes":
        print(json.dumps(wait(nodes,120)));return
    secret=root/"management.token"
    client=RideClient(management,token=secret.read_text().strip(),timeout=10)
    placement={"node:"+head:.001}
    appstate=state/"active.json"
    def plan(model,initial,revision):
        config={"id":name,"endpoint":endpoint,"external_scaler_enabled":True,"args":{
            "ingress_deployment_config":{"num_replicas":1,"autoscaling_config":None},
            "llm_configs":[{"model_loading_config":{"model_id":model["id"],"model_source":str(root/"models"/model["revision"])},
                "engine_kwargs":{"tensor_parallel_size":model["tp"],"max_model_len":model["max_model_len"],
                                 "gpu_memory_utilization":model["gpu_memory_utilization"],"distributed_executor_backend":"ray",
                                 "enforce_eager":True},"deployment_config":{"num_replicas":initial,"autoscaling_config":None}}]}}
        sha=digest(encoded(config))
        path=state/(sha+".json");write(path,config)
        spec=dict(id=name,endpoint=endpoint,type="ray-serve-llm",configuration=str(path),configuration_sha256=sha,model=model["id"],resources=placement,num_cpus=0)
        return {"schema":"ride.deployment/v1","name":c["id"],"ray":{"mode":"existing","address":dashboard},
                "management":{"endpoint":management,"listen":f"127.0.0.1:{ports['management']}","node_ip":head,
                "state_file":str(state/("management-"+revision+".json")),"resources":placement,"connect_ray":True,
                "production_writes":True,"management_token_file":str(secret)},
                "model_services":[spec],"controllers":[],"readiness_timeout_seconds":900}
    def describe():
        actual,dep=ServeCapacity.discover(dashboard,"/"+name,token=token)
        cap=ServeCapacity(dashboard,actual,dep,token=token)
        return actual,dep,cap
    mod="instance-"+c["id"]
    def ensure_mod():
        actual,dep,_=describe()
        operator=c["id"]+"-operator"
        cfg=dict(schema="ride.controller/v1",id=mod,role="serve-instance",endpoint=dashboard,application=actual,
                 deployment=dep,maximum=c["instance_controller"]["maximum"],writer=operator,token_file=str(root/"instance.token"),
                 request_level_drain=True,state_file=str(state/("instance-"+actual+".sqlite")))
        sha=digest(encoded(cfg))
        path=state/(sha+".json");write(path,cfg)
        spec=dict(id=mod,type="instance-serve-scaling",endpoint=dashboard,configuration=str(path),configuration_sha256=sha,
                  executor="ray",resources=placement,num_cpus=0)
        op="register-"+actual
        receipt=client.controllers.start(mod,spec,operation_id=op,expected_job_id=None)
        def ready():
            row=client.controllers.describe(mod)
            if row.get("job_status") in ("FAILED","STOPPED","SUCCEEDED"):raise RuntimeError("Controller exited: "+str(row))
            return row if row.get("job_id")==receipt["job_id"] and row.get("ready") else None
        return wait(ready,120)
    def scale(target):
        actual,dep,cap=describe()
        before=cap.observe()
        if before["target"]!=target:
            actor=ray.get_actor(writer_name(actual,dep),namespace="ride-instance-mods")
            snapshot=ray.get(actor.observe.remote())
            msg=make_action(snapshot,"set_capacity",{"target":target},operation_id="capacity-"+uuid.uuid4().hex,actor_id=c["id"]+"-operator")
            receipt=ray.get(actor.apply.remote(msg,(root/"instance.token").read_text().strip()))
            write(state/(msg["operation_id"]+".json"),{"request":msg,"receipt":receipt,"before":before})
            print(json.dumps({"instance_action":receipt}),flush=True)
        def settled():
            value=cap.observe()
            return value if value["target"]==value["ready"]==len(value["replicas"])==target else None
        return wait(settled,900)
    def retire(active):
        if active.get("mod_job"):
            client.controllers.stop(mod,expected_job_id=active["mod_job"])
            wait(lambda: str(jobs.get_job_status(active["mod_job"])) in ("FAILED","STOPPED","SUCCEEDED"),120)
        deployment=Deployment(active["plan"],state/active["revision"])
        try:deployment.stop()
        finally:deployment.close()
        wait(lambda: not any(a.startswith(name+"-") for a in serve.status().applications),180)
        wait(lambda: not any(j.submission_id==active.get("management_job") and str(j.status)=="RUNNING" for j in jobs.list_jobs()),90)
    if action in ("deploy","upgrade","rollback"):
        wait(nodes,120)
        desired=c["model"]
        target=desired["replicas"]
        if action=="rollback":desired=read(state/"previous-model.json");target=desired["replicas"]
        active=read(appstate) if appstate.exists() else None
        if active and {k:v for k,v in active["model"].items() if k!="replicas"}!={k:v for k,v in desired.items() if k!="replicas"}:
            # Older journals can still contain the initial capacity after a scale action.
            _, _, capacity = describe()
            previous = dict(active["model"], replicas=capacity.observe()["target"])
            retire(active)
            write(state/"previous-model.json", previous)
            active=None
            appstate.unlink()
        if not active:
            revision=uuid.uuid4().hex[:12]
            active={"revision":revision,"model":desired,"plan":plan(desired,target,revision)}
            write(appstate,active)
        serve.start(proxy_location="HeadOnly",http_options={"host":head,"port":ports["serve"],"request_timeout_s":None})
        deployment=Deployment(active["plan"],state/active["revision"])
        try:
            deployment.up()
            active["management_job"]=deployment.management_submission()["submission_id"]
        finally:deployment.close()
        active["mod_job"]=ensure_mod()["job_id"];write(appstate,active)
        settled = scale(target)
        active["model"] = dict(desired, replicas=settled["target"])
        write(appstate, active)
        print(json.dumps(settled));return
    if action=="fault-replica":
        from ray.util.state import get_actor
        actual,dep,cap=describe()
        before=cap.observe()
        candidate=next(r for r in before["replicas"] if r["state"]=="RUNNING" and r["node_ip"]!=head)
        entry=get_actor(id=candidate["actor_id"])
        if not entry.name or actual not in entry.name or entry.ray_namespace!="serve":
            raise ValueError("Could not verify the named actor belongs to this application")
        actor=ray.get_actor(entry.name,namespace=entry.ray_namespace)
        if actor._actor_id.hex()!=candidate["actor_id"]:raise RuntimeError("Actor changed before fault")
        ray.kill(actor,no_restart=True)
        def recovered():
            now=cap.observe()
            if now["ready"]==before["target"] and candidate["actor_id"] not in {r["actor_id"] for r in now["replicas"]}:return now
        print(json.dumps({"fault":candidate,"before":before,"after":wait(recovered,900)}));return
    if action=="scale":print(json.dumps(scale(int(params[0]))));return
    if action=="retire":
        if appstate.exists():
            retire(read(appstate));appstate.unlink()
        return
    if action=="logs":
        target=params[0]
        row=client.controllers.describe(mod) if target=="instance" else client.models.describe(name)
        print(jobs.get_job_logs(row["job_id"]));return
    if action=="status":
        actual,dep,cap=describe()
        print(json.dumps({"nodes":nodes(),"application":actual,"deployment":dep,"capacity":cap.observe(),
                          "mod":client.controllers.describe(mod),"model":client.models.describe(name)},default=str));return
    if action=="verify":
        actual,dep,cap=describe()
        model=read(appstate)["model"]["id"]
        def request(i):
            rid="ride-accept-"+uuid.uuid4().hex
            body={"model":model,"messages":[{"role":"user","content":f"Give a short sentence about planet {i}."}],"max_tokens":32}
            req=Request(endpoint+"/v1/chat/completions",data=encoded(body),headers={"Content-Type":"application/json","X-Request-ID":rid})
            with urlopen(req,timeout=None) as response:
                server_id=response.headers.get("X-Request-ID")
                out=json.load(response)
            if out["model"]!=model or not out["choices"][0]["message"]["content"] or out["usage"]["completion_tokens"]<=0:raise RuntimeError(str(out))
            return {"request_id":rid,"server_request_id":server_id,"response":out}
        with concurrent.futures.ThreadPoolExecutor(16) as pool: responses=list(pool.map(request,range(32)))
        record={"nodes":nodes(),"app":actual,"deployment":dep,"capacity":cap.observe(),"requests":responses,"mod":client.controllers.describe(mod)}
        write(state/("verify-"+uuid.uuid4().hex+".json"),record)
        observed = record["capacity"]
        required = c["model"]["replicas"]
        if not (record["nodes"] and record["mod"]["ready"] and
                observed["target"] == observed["ready"] == len(observed["replicas"]) == required):
            raise RuntimeError(f"Acceptance expected {required} Ready replicas, observed {observed}")
        print(json.dumps(record));return
    raise ValueError(action)


if __name__=="__main__":main()
