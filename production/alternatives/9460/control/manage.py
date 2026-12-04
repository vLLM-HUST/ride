"""Manage only the private 9460 RIDE management Job and its read-only observer."""
import argparse
import fcntl
import hashlib
import importlib.metadata as md
import json
import os
import re
from pathlib import Path
import secrets
import shlex
import socket
import sys
import time
import zipfile
from http.server import ThreadingHTTPServer

BASE=Path("/workspace/home/ride-production-260")
HERE=Path(__file__).resolve().parent
PY=BASE/"venv/bin/python"
MGMT="http://127.0.0.1:18676"
OBSERVER="http://127.0.0.1:18677"
NAME="system-observer"
WORKSPACE="admin/myc-ride-prod-260"
APPS="/api/serve/applications/"
RELEASE="first"


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def data(path):
    return json.loads(path.read_bytes())


def put(path, value):
    raw=json.dumps(value,sort_keys=True).encode()
    if path.exists():
        check(path.read_bytes()==raw,"stored identity differs: "+path.name)
    else:
        tmp=path.with_name("."+path.name+"-"+secrets.token_hex(5))
        try:
            with tmp.open("xb") as out:
                out.write(raw);out.flush();os.fsync(out.fileno())
            os.link(tmp,path)
        finally:
            tmp.unlink(missing_ok=True)


def token(path,create=False):
    if create and not path.exists():
        with os.fdopen(os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"w") as f:
            f.write(secrets.token_hex(32))
    check(path.is_file() and not path.is_symlink() and path.stat().st_uid==os.getuid() and
          path.stat().st_mode&0o077==0,"credential file identity or permissions differ")
    return path.read_text().strip()


def locked_install():
    from packaging.utils import parse_wheel_filename
    lock=data(HERE/"packages.json")
    for name, expected in lock.items():
        bundled=HERE/"wheels"/name
        wheel=bundled if bundled.is_file() else BASE/"artifacts"/name
        check(sha(wheel)==expected,"wheel hash mismatch: "+name)
        project,version,_,_=parse_wheel_filename(name)
        install=md.distribution(project)
        check(install.version==str(version),"installed distribution drift: "+project)
        with zipfile.ZipFile(wheel) as z:
            for entry in z.namelist():
                if entry.endswith((".py",".dist-info/METADATA",".dist-info/entry_points.txt")):
                    check(Path(install.locate_file(entry)).read_bytes()==z.read(entry),"installed wheel member drift: "+entry)
    kinds={e.name for e in md.entry_points(group="ride.controllers")}
    check({"serve-kv","instance-serve-scaling","request-throttling-managed","runtime-observer","readiness-history"}<=kinds,"missing official plugin")
    return sorted(kinds)


def binding():
    check(socket.gethostname().startswith("ray-admin-myc-ride-prod-260-head-") and Path(sys.prefix)==PY.parents[1],
          "target must be the owned head and isolated interpreter")
    a=data(BASE/"active.json")
    check(a["dashboard"]=="http://127.0.0.1:18675"
          and Path(a["scope"])==BASE/"runs"/a["run"] and Path(a["token_file"])==BASE/"management/ray.token",
          "wrong private generation")
    topology=data(Path(a["scope"])/"topology.json")
    nodes_expected=topology["nodes"]
    head=topology["head"]
    check(topology["uid"]=="d78af184-4292-470a-91a7-1b631a1de800" and topology["owner"]=="admin"
          and topology["raycluster"]=="ray-admin-myc-ride-prod-260" and len(nodes_expected)==4 and
          head==a["head"] and nodes_expected[head]["pod"]==socket.gethostname() and
          nodes_expected[head]["role"]=="head" and a["gcs"]==head+":18379","private topology or owner changed")
    auth=token(Path(a["token_file"]))
    os.environ.update(RAY_AUTH_TOKEN=auth,RAY_AUTH_MODE="token")
    os.environ.pop("RAY_ADDRESS",None)
    os.environ.pop("RAY_API_SERVER_ADDRESS",None)
    import ray
    import requests
    from ray.job_submission import JobSubmissionClient
    check(ray.__version__=="2.60.0","requires Ray 2.60.0")
    ray.init(address=a["gcs"],namespace="ride9460-control",ignore_reinit_error=True,logging_level="ERROR")
    nodes=[n for n in ray.nodes() if n["Alive"]]
    check(len(nodes)==4 and {n["NodeManagerAddress"] for n in nodes}==set(nodes_expected)
          and all(n["Resources"].get("NPU")==n["Resources"].get("ride9460")==1 for n in nodes),
          "four dedicated 9460 members required")
    headers={"Authorization":"Bearer "+auth}
    jobs=JobSubmissionClient(a["dashboard"],headers=headers)
    check(jobs.get_address().rstrip("/")==a["dashboard"],"Ray Jobs SDK selected another cluster")
    with requests.Session() as http:
        http.trust_env=False
        r=http.get(a["dashboard"]+"/api/version",headers=headers,timeout=5)
        r.raise_for_status()
        check(r.json()["ray_version"]=="2.60.0","private Dashboard version drift")
    check(ray.get_runtime_context().gcs_address==a["gcs"],"wrong Ray GCS")
    return a,jobs


def owner(active):
    scope=BASE/"control-state"/active["run"]/management_job(active)
    scope.mkdir(mode=0o700,parents=True,exist_ok=True)
    check(not scope.is_symlink() and scope.stat().st_uid==os.getuid() and scope.stat().st_mode&0o077==0,"unsafe state")
    return scope


def cmd(scope):
    return shlex.join([str(PY),str(Path(__file__).resolve()),"serve", "--expected-run",scope.parent.name]
                      + (["--release",RELEASE] if RELEASE!="first" else []))


def get_job(client,name):
    return next((j for j in client.list_jobs() if j.submission_id==name),None)


def service(a, jobs, scope):
    from ride.runtime import Runtime
    from ride.server import handler
    locked_install()
    key=scope/"management.token"
    cfg=dict(name="RIDE 9460",workspace=WORKSPACE,state_file=str(scope/"runtime.json"),
             ray_address=a["dashboard"],deployment="ray",production_writes=True,management_token_file=str(key))
    runtime=Runtime(cfg,client=jobs)
    try:
        with ThreadingHTTPServer(("127.0.0.1",18676),handler(cfg,runtime)) as server:
            put(scope/"runtime-owner.json",dict(run=scope.parent.name,job=management_job(a),runtime=runtime.state["run_id"],
                                               management=MGMT,workspace=WORKSPACE))
            server.serve_forever()
    finally:
        runtime.close()


def management_job(a):
    identity=hashlib.sha256((a["run"]+sha(Path(__file__))+sha(HERE/"packages.json")+sha(HERE/"retire_control.py")+
                             ("" if RELEASE=="first" else ":"+RELEASE)).encode()).hexdigest()
    return "ride-9460-control-"+identity[:20]


def wait(checker, timeout=120):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        try:
            row=checker()
        except (OSError,ConnectionError):
            row=None
        if row:return row
        time.sleep(1)
    raise RuntimeError("timed out waiting for an owned control resource")


def manage(action, a, jobs, scope):
    import requests
    from ride.sdk import RideClient
    name=management_job(a)
    prior=get_job(jobs,name)
    if prior:
        check(prior.entrypoint==cmd(scope),"management Job entrypoint differs")
    if action=="start":
        locked_install()
        token(scope/"management.token",create=True)
        if not prior:
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
                probe.bind(("127.0.0.1",18676))
            jobs.submit_job(submission_id=name,entrypoint=cmd(scope),entrypoint_num_cpus=0,
                            entrypoint_resources={"node:__internal_head__":0.001},
                            runtime_env={"env_vars":{"PYTHONPATH":str(HERE/"plugins"),"PATH":os.environ["PATH"]}})
    if action=="stop" and (scope/"stopped.json").exists():
        check(prior and prior.status.is_terminal() and data(scope/"stopped.json")["job"]==name,"retirement identity drift")
        return data(scope/"stopped.json")
    check(prior or action=="start","owned management job absent")
    sdk=RideClient(MGMT,token=token(scope/"management.token"),timeout=5)
    owner_file=scope/"runtime-owner.json"
    def live_status():
        j=get_job(jobs,name)
        if j and j.status.is_terminal():
            raise RuntimeError("owned management Job terminated: "+str(j.status))
        if not j or not owner_file.exists():return None
        result=sdk.status()
        own=data(owner_file)
        check(result["run_id"]==own["runtime"] and own["run"]==a["run"] and own["job"]==name and
              result["workspace"]==WORKSPACE,"unrelated RIDE Runtime")
        return result
    status=wait(live_status)
    specpath=scope/"observer.json"
    writer_config=dict(schema="ride.controller/v1",role="runtime-observer",id=NAME,endpoint=OBSERVER,
                       runtime=MGMT,state_file=str(scope/"observer.sqlite"))
    spec=dict(id=NAME,type="runtime-observer",executor="ray",endpoint=OBSERVER,configuration=str(specpath),
              num_cpus=0,resources={"node:__internal_head__":0.001},runtime_env={"env_vars":{
                    "PATH":str(PY.parent)+os.pathsep+os.environ["PATH"],"PYTHONPATH":str(HERE/"plugins")}})
    if action=="start":
        put(specpath,writer_config)
        spec["configuration_sha256"]=sha(specpath)
        result=sdk.controllers.start(NAME,spec,operation_id="observe-"+a["run"],expected_job_id=None)
        put(scope/"observer-owner.json",dict(run=a["run"],job_id=result["job_id"],resource=NAME))
    observed=data(scope/"observer-owner.json")
    check(observed["run"]==a["run"] and observed["resource"]==NAME,"observer owner mismatch")
    def ready():
        row=sdk.controllers.describe(NAME)
        check(row["job_id"]==observed["job_id"],"unrelated observer")
        return row if row.get("ready") else None
    if action=="stop":
        from retire_control import reconciled
        def terminal_bindings():
            response=requests.get(a["dashboard"]+APPS,headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]},timeout=8)
            response.raise_for_status()
            return reconciled(scope,sdk.status(),lambda key:jobs.get_job_status(key).value,response.json()["applications"])
        terminal_bindings()
        observer=sdk.controllers.describe(NAME)
        check(observer["job_id"]==observed["job_id"],"unrelated observer")
        if observer["job_status"] not in ("FAILED","STOPPED","SUCCEEDED"):
            sdk.controllers.stop(NAME,expected_job_id=observed["job_id"])
        wait(lambda:jobs.get_job_status(observed["job_id"]).is_terminal())
        retired=terminal_bindings()
        jobs.stop_job(name)
        wait(lambda:jobs.get_job_status(name).is_terminal())
        row=dict(job=name,observer=observed["job_id"],management_status=jobs.get_job_status(name).value,
                 observer_status=jobs.get_job_status(observed["job_id"]).value,terminal_resources=retired)
        put(scope/"stopped.json",row)
        return row
    mod=wait(ready)
    with requests.Session() as http:
        http.trust_env=False
        denied=http.post(MGMT+"/api/v1/controllers/"+NAME+"/stop",json={"expected_job_id":"invalid"},timeout=5)
        check(denied.status_code==403,"uncredentialed write was not rejected")
        served=http.get(a["dashboard"]+APPS,headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]},timeout=5)
        served.raise_for_status()
    status=sdk.status()
    apps={k:{"status":v.get("status"),"route":v.get("route_prefix")} for k,v in served.json()["applications"].items()}
    with requests.Session() as http:
        http.trust_env=False
        evidence={}
        for url,h in [(a["dashboard"],{"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]}),("http://127.0.0.1:8265",{})]:
            ver=http.get(url+"/api/version",headers=h,timeout=5);ver.raise_for_status()
            v=ver.json()["ray_version"]
            check(v==("2.60.0" if url==a["dashboard"] else "2.48.0"),"Dashboard version drift")
            evidence[url]={"version":v,"jobs":{}}
            for i in (name,observed["job_id"]):
                r=http.get(url+"/api/jobs/"+i,headers=h,timeout=5)
                if url==a["dashboard"]:
                    check(r.status_code==200 and r.json().get("submission_id")==i and r.json().get("status")=="RUNNING","private Job unverified")
                else:
                    check(r.status_code==404,"Job present on outer cluster")
                evidence[url]["jobs"][i]=r.status_code
    job=get_job(jobs,observed["job_id"])
    check(job and job.status.value=="RUNNING" and mod["status"]["status"]=="ok","observer lacks independent live readback")
    return dict(private_generation=a["run"],management=MGMT,management_job=name,runtime=status["run_id"],
                workspace=WORKSPACE,observer_job=job.submission_id,observer=mod["identity"],observation=mod["status"],
                managed_models=[{"id":m["id"],"job_id":m["job_id"]} for m in status["model_services"]],
                independently_listed_serve_applications=apps,unauthorized_write=denied.status_code,
                installed_mod_kinds=locked_install(),installed_wheels=data(HERE/"packages.json"),dashboard_readbacks=evidence)


def main():
    global RELEASE
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action",choices=["start","status","stop","serve"])
    cli.add_argument("--expected-run",required=True)
    cli.add_argument("--release",default="first")
    args=cli.parse_args()
    check(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}",args.release),"invalid management release label")
    RELEASE=args.release
    a,jobs=binding()
    check(a["run"]==args.expected_run,"private generation changed")
    scope=owner(a)
    if args.action=="serve":return service(a,jobs,scope)
    with (scope/"operator.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        print(json.dumps(manage(args.action,a,jobs,scope),indent=2))


if __name__=="__main__":
    main()
