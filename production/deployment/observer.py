"""Outer Ray Job reads live service identity or signals scoped maintenance."""
import json
from pathlib import Path
import time


def examine(run, profile, action, expected):
    import requests
    from pathlib import Path
    root=Path(profile["shared"])/"production"/run
    if action in ("vacant","removed"):
        import socket
        for port in [profile[k] for k in ("http_port","dashboard_port","management_port")]:
            with socket.socket() as sock:
                sock.settimeout(3)
                if sock.connect_ex(("127.0.0.1",port))==0:
                    raise ValueError("Endpoint still listening; cannot abandon generation")
        if action=="vacant":return dict(run=run,closed_ports=[profile[k] for k in ("http_port","dashboard_port","management_port")])
    end=time.monotonic()+700
    while not (root/"ready.json").is_file():
        if (root/"finished").exists() or time.monotonic()>end:
            raise RuntimeError("Service did not become Ready")
        time.sleep(2)
    ready=json.loads((root/"ready.json").read_text())
    if ready["run"]!=run or ready["versions"]!=profile["wheels"] or not ready["application"].startswith(profile["application"]+"-"):
        raise ValueError("Receipt does not match release")
    if expected is not None and ready!=expected:
        raise ValueError("Deployment no longer matches exact accepted generation")
    if action=="removed":
        receipt=json.loads((root/"removed.json").read_text())
        if receipt["job"]!=ready["job"] or receipt["application"]!=ready["application"] or receipt["gpu"]!=4 or receipt["apps"]:
            raise ValueError("Resource reconciliation failed")
        return dict(ready=ready,removed=receipt,closed_ports=[profile[k] for k in ("http_port","dashboard_port","management_port")])
    http=requests.Session()
    http.trust_env=False
    mgmt=ready["management"]
    denied=http.post(mgmt+"/api/v1/controllers/production-auth-probe/stop",
                     json={"expected_job_id":"no-such-job"},timeout=5)
    if denied.status_code!=403:raise ValueError("Management failed closed-write probe")
    state=http.get(mgmt+"/api/v1/status",timeout=15)
    state.raise_for_status()
    status=state.json()
    models=[m for m in status["model_services"] if m["job_status"]=="RUNNING"]
    if profile["shape"]=="native":
        if models or ready["job"]!="ride-native-"+run:raise ValueError("Native baseline model unexpectedly managed by RIDE")
    elif len(models)!=1 or models[0]["job_id"]!=ready["job"] or models[0]["ready"] is not True:
        raise ValueError("RIDE model identity differs")
    if action in ("remove","can_remove"):
        active=[c["id"] for c in status["controllers"] if c["job_status"] in ("PENDING","RUNNING")]
        if active:raise ValueError("Stop and drain the active Mods through RIDE before maintenance: "+str(active))
        pending=[p.stem for p in (root/"checks").glob("*.request") if not p.with_suffix(".json").exists()]
        if pending:raise ValueError("Qualification operations are still active: "+str(pending))
        if action=="can_remove":return dict(ready=ready,active_mods=[],pending_checks=[])
        (root/"remove").touch()
        return dict(ready=ready,remove_requested=True)
    endpoint=ready["endpoint"]
    cat=http.get(endpoint+"/v1/models",timeout=10)
    cat.raise_for_status()
    ids=sorted(m["id"] for m in cat.json()["data"])
    if ids!=sorted(profile["models"]):raise ValueError("Catalog drift")
    schema=http.get(endpoint+"/openapi.json",timeout=6)
    schema.raise_for_status()
    routes=set(schema.json()["paths"])
    if "/v1/chat/completions" not in routes:
        raise ValueError("OpenAPI schema does not describe the actual model ingress")
    forbidden={"/reset_prefix_cache","/collective_rpc","/sleep","/wake_up","/pause","/resume"}
    if forbidden & routes:
        raise ValueError("Unexpected engine management routes: "+str(sorted(forbidden & routes)))
    excluded=sorted(forbidden-routes)
    answers={}
    for name in ids:
        reply=http.post(endpoint+"/v1/chat/completions",json={"model":name,"temperature":0,
             "messages":[{"role":"user","content":"Name one planet."}],"max_tokens":16})
        reply.raise_for_status()
        answer=reply.json()
        if answer["model"]!=name or not answer["choices"][0]["message"]["content"] or not answer["usage"]["completion_tokens"]:
            raise ValueError("Generation failed: "+name)
        answers[name]={"usage":answer["usage"],"response_id":answer["id"]}
    return dict(ready=ready,models=answers,excluded_routes=excluded,
                controllers=[c["id"] for c in status["controllers"]],runtime=status["run_id"])


def gpu_snapshot(ip,uuid):
    import subprocess
    import ray
    if ray.util.get_node_ip_address()!=ip:raise ValueError("GPU readback ran on the wrong node")
    def query(args):
        return subprocess.check_output(["nvidia-smi","-i",uuid,*args,"--format=csv,noheader,nounits"],text=True,timeout=15).splitlines()
    if query(["--query-gpu=uuid"])!=[uuid]:raise ValueError("Physical GPU identity mismatch")
    processes=[]
    for line in query(["--query-compute-apps=gpu_uuid,pid,used_gpu_memory"]):
        got,pid,mib=[x.strip() for x in line.split(",")]
        if got!=uuid:raise ValueError("GPU process query returned wrong device")
        processes.append(dict(pid=int(pid),used_mib=int(mib)))
    return dict(node=ip,uuid=uuid,processes=sorted(processes,key=lambda r:r["pid"]))


def observe(run,profile,action,expected):
    import ray
    ray.init(address="auto")
    result=ray.get(ray.remote(num_cpus=0,resources={"node:"+profile["head"]:0.001},
                              max_retries=0)(examine).remote(run,profile,action,expected))
    if action in ("removed","vacant"):
        free=ray.available_resources().get("GPU",0)
        if free!=4:raise RuntimeError("Four physical reservation slots not free on outer Ray")
        result["outer_free_gpus"]=free
        nodes=sorted(profile["nodes"].items())
        probe=ray.remote(num_cpus=0,max_retries=0)(gpu_snapshot)
        result["physical"]=ray.get([probe.options(resources={"node:"+ip:.001}).remote(ip,uuid) for ip,uuid in nodes])
        if any(n["processes"] for n in result["physical"]):
            raise ValueError("Dedicated GPU still has active compute processes")
    return result
