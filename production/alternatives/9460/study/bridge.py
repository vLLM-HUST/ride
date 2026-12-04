"""Bind and run the unchanged performance protocol inside the private 9460 Ray workspace."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from urllib.request import ProxyHandler,Request,build_opener

BASE=Path("/workspace/home/ride-production-260")
HERE=Path(__file__).resolve().parent
TOOLS=HERE/"production/serving"
CANDIDATE=HERE/"p6-candidate.json"
VARIANT=hashlib.sha256(CANDIDATE.read_bytes()).hexdigest() if CANDIDATE.is_file() else None
ARTIFACT=BASE/"p6-candidates"/VARIANT if VARIANT else BASE
NATIVE_SOURCE=ARTIFACT/"native" if VARIANT else BASE/"serving"
APP="myc-ride-9460-p6-"+VARIANT[:12] if VARIANT else "myc-ride-9460-qwen"
MGMT="http://127.0.0.1:18676"
NAME="qwen-0.5b"
STUDY=ARTIFACT/"p6-study"


def check(ok,why):
    if not ok:raise ValueError(why)


def read(path):
    return json.loads(path.read_bytes())


def object_hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def shape_generation(run,runtime,mode,operation):
    parts=[run,mode,operation]
    if CANDIDATE.exists() and read(CANDIDATE).get("engine_profile"):
        parts.extend([runtime,VARIANT])
    return "prod-"+object_hash(parts)[:16]


def sha(path):
    with path.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()


def private(path):
    path.mkdir(mode=0o700,parents=True,exist_ok=True)
    check(not path.is_symlink() and path.stat().st_uid==os.getuid() and path.stat().st_mode&0o077==0,"unowned qualification directory")
    return path


def keep(path,value):
    raw=json.dumps(value,indent=2,sort_keys=True)+"\n"
    if path.exists():check(json.loads(raw)==read(path),"frozen qualification data changed: "+path.name)
    else:
        with path.open("x") as f:f.write(raw)


def get(url, token=None):
    req=Request(url,headers={"Authorization":"Bearer "+token} if token else {})
    with build_opener(ProxyHandler({})).open(req,timeout=25) as r:return json.load(r)


def current(expected):
    active=read(BASE/"active.json")
    check(expected==active["run"] and active["dashboard"]=="http://127.0.0.1:18675" and active["resource"]=="NPU","wrong private cluster")
    # Ray native authentication is initialized by importing its extension.
    token=(BASE/"management/ray.token").read_text().strip()
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=token,RAY_ADDRESS=active["gcs"])
    return active,token


def native_receipt(active,token):
    dash=active["dashboard"]
    jobs=get(dash+"/api/jobs/",token)
    source=NATIVE_SOURCE/"serve_qwen.py"
    digest=sha(source)
    owner=read(NATIVE_SOURCE/("owner-"+active["run"]+".json"))
    job=APP+"-"+digest[:12]
    actual,=[j for j in jobs if j.get("submission_id")==job]
    expected=shlex.join([str(BASE/"venv/bin/python"),"-u",str(source),"deploy","--gcs",active["gcs"]])
    check(actual["status"]=="RUNNING" and actual["entrypoint"]==expected and actual["job_id"]==owner["job_id"]
          and owner["sha256"]==digest and owner["gcs"]==active["gcs"] and owner["app"]==APP,"native source or Ray Job ownership changed")
    details=get(dash+"/api/serve/applications/",token)
    app=details["applications"][APP]
    check(app["status"]=="RUNNING" and app["last_deployed_time_s"]==owner["deployed"] and len(details["applications"])==1,
          "native application identity changed")
    endpoint="http://127.0.0.1:18671"+app["route_prefix"].rstrip("/")
    catalog=get(endpoint+"/v1/models")
    check([m["id"] for m in catalog["data"]]==[NAME],"single-model native calibration required")
    messages=get(dash+"/api/jobs/"+job+"/logs",token)["logs"]
    configs=[json.loads(l[len("RIDE_9460_CONFIG "):]) for l in messages.splitlines() if l.startswith("RIDE_9460_CONFIG ")]
    config,=configs
    check(config["model_loading_config"]["model_id"]==NAME and config["deployment_config"]["num_replicas"]==1,"initial native configuration differs")
    if VARIANT:
        policy=read(CANDIDATE)
        check(config["log_engine_metrics"] is policy["log_engine_metrics"] and config["engine_kwargs"]["disable_log_stats"] is policy["disable_log_stats"],
              "native and managed arms require engine telemetry")
    management,=[j for j in jobs if (j.get("submission_id") or "").startswith("ride-9460-control-") and j["status"]=="RUNNING"]
    manager=BASE/"control-state"/active["run"]/management["submission_id"]
    key=manager/"management.token"
    check(key.exists() and not key.is_symlink() and not key.stat().st_mode&0o077,"missing private control identity")
    state=get(MGMT+"/api/v1/status",key.read_text().strip())
    identity=read(manager/"runtime-owner.json")
    check(identity["job"]==management["submission_id"] and identity["runtime"]==state["run_id"] and state["workspace"]=="admin/myc-ride-prod-260","RIDE Runtime owner changed")
    check(not [m for m in state["model_services"] if m["job_status"] in ("RUNNING","PENDING")],"native model unexpectedly managed by RIDE")
    return config,key,dict(application=APP,epoch=app["last_deployed_time_s"],job=job,driver=actual["job_id"],
                           source_sha256=digest,endpoint=endpoint,model=NAME,manager=management["submission_id"],
                           runtime=state["run_id"],external_scaler=app["external_scaler_enabled"])


def release_versions():
    import importlib.metadata as md
    import ray
    from fastapi import __version__ as fastapi
    from starlette import __version__ as starlette
    lock=read(BASE/"artifacts/hashes.json")
    for name,digest in lock.items():check(sha(BASE/"artifacts"/name)==digest,"wheel changed: "+name)
    packages={d.metadata["Name"]:md.version(d.metadata["Name"]) for d in md.distributions() if d.metadata.get("Name")}
    toolkit=BASE/"source"
    candidate={}
    if VARIANT:
        desc=read(CANDIDATE)
        overlay=ARTIFACT/"packages"
        wheel=HERE/desc["wheel"]
        check(sha(wheel)==desc["sha256"],"candidate Request wheel differs")
        installed,=[dist for dist in md.distributions(path=[str(overlay)]) if
                    dist.metadata["Name"].lower().replace("_","-")=="vllm-hust-thunderagent-controller"]
        check(installed.version==desc["version"],"candidate Request metadata differs")
        import zipfile
        with zipfile.ZipFile(wheel) as z:
            for entry in z.namelist():
                if entry.endswith(".py"):
                    check(hashlib.sha256(z.read(entry)).hexdigest()==sha(overlay/entry),"installed candidate source differs")
        candidate.update(request_mod=dict(**desc,overlay=str(overlay),descriptor_sha256=VARIANT))
    return dict(**candidate,wheels=lock,versions=packages,actual_http=[fastapi,starlette],
        hardware_image=sorted({p["image"] for p in read(Path(read(BASE/"active.json")["scope"])/"topology.json")["nodes"].values()}),
        compat_source={p.name:sha(p) for p in [toolkit/"ray_serve_compat023.py",toolkit/"sitecustomize.py"]},
        ray_abi=read(BASE/"artifacts/sources.json")["wheel_sha256"],
        ingress_sha256=sha(Path(ray.__file__).parent/"llm/_internal/serve/core/ingress/ingress.py"),
        policy_sha256=sha(TOOLS/"protocol.json"))


def native(active,token):
    config,key,owner=native_receipt(active,token)
    generation="prod-"+object_hash([active["run"],owner["job"],owner["epoch"]])[:16]
    campaign=private(STUDY/active["run"])
    scope=private(campaign/"generations"/generation)
    root=private(campaign/"study")
    inventory=read(HERE/"npu-pods.json")
    expected=read(Path(active["scope"])/"topology.json")["nodes"]
    check({p["metadata"]["uid"] for p in inventory["items"]}=={n["uid"] for n in expected.values()},"hardware input from wrong generation")
    keep(scope/"npu-pods.json",inventory)
    keep(scope/"head.json",active["gcs"])
    keep(scope/"native-owner.json",owner)
    versions=release_versions()
    keep(scope/"versions.json",versions)
    keep(scope/"models.json",{"args":{"llm_configs":[config]}})
    # The exact workspace Job/API/Serve provenance remains visible in native-owner.json.
    # Acquisition of package, hardware and model identity is independent of the native process.
    keep(scope/"ready.json",dict(run=generation,job=owner["job"],models={NAME:owner["model"]},
         versions=versions,endpoint=owner["endpoint"],management=MGMT,application=APP,
         routing_env={"RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING":"0"},private_run=active["run"]))
    if not (scope/"management.token").exists():os.link(key,scope/"management.token")
    check(os.path.samefile(key,scope/"management.token"),"wrong management capability")
    os.environ.update(RIDE_RUN_DIR=str(scope),RIDE_CAMPAIGN_DIR=str(campaign),RIDE_SHAPE="native",
        RIDE_HARDWARE_PROFILE="9460-ascend",RIDE_MODEL_URL=owner["endpoint"],RIDE_DASHBOARD_URL=active["dashboard"],
        RIDE_MANAGEMENT_URL=MGMT,RIDE_MANAGEMENT_TOKEN_FILE=str(key),RIDE_APPLICATION=APP)
    return scope,root,config


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("bind","verify","calibrate","freeze"))
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-binding")
    a=p.parse_args()
    active,token=current(a.expected_run)
    scope,root,config=native(active,token)
    with (root.parent/"operation.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        binding=root/"binding.json"
        create=a.action=="bind" and not binding.exists()
        subprocess.run([sys.executable,str(TOOLS/"binding.py"),"create" if create else "verify",str(root)],check=True)
        if a.action=="bind" and create:subprocess.run([sys.executable,str(TOOLS/"binding.py"),"verify",str(root)],check=True)
        if a.action != "bind":
            check(a.expected_binding==sha(binding),"live binding seal required")
        if a.action in ("calibrate","freeze"):
            shape=get(active["dashboard"]+"/api/serve/applications/",token)["applications"][APP]
            state=get(MGMT+"/api/v1/status",Path(os.environ["RIDE_MANAGEMENT_TOKEN_FILE"]).read_text().strip())
            check(not [c for c in state["controllers"] if c["job_status"] in ("RUNNING","PENDING")],"stop active Mods before native calibration")
            check(len([d for d in shape["deployments"].values() if d["status"]=="HEALTHY"])==2,"native model capacity changed")
            subprocess.run([sys.executable,str(TOOLS/"measure.py"),a.action,str(root),"--model",NAME,
                            "--tokenizer",config["model_loading_config"]["model_source"],"--ray-address",active["gcs"]],check=True)
        print("RIDE_STUDY "+json.dumps(dict(action=a.action,run=scope.name,private_run=active["run"],
              binding_sha256=sha(binding),binding=read(binding),identity=read(root/(scope.name+"-identity.json")),
              workspace_path=str(root),attestation=read(scope/"npu-attestation.json"),model=read(scope/"models.json"),
              native_owner=read(scope/"native-owner.json"),versions_sha256=sha(scope/"versions.json")),sort_keys=True))

if __name__=="__main__":main()
