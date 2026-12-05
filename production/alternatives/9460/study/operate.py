"""Stage immutable qualification code and call a named, live 9460 study job."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile

HERE=Path(__file__).resolve().parent
REPO=HERE.parents[3]
DEPLOY="/workspace/home/ride-production-260"
SSH=["ssh","-o","BatchMode=yes","-o","ConnectTimeout=8","npc-tohk-209"]
K=["kubectl","-n","coder-workspaces"]


def call(cmd,**kwargs):
    return subprocess.run([*SSH,shlex.join(cmd)],check=True,**kwargs)


def collect(extra=None):
    files={p.name:p.read_bytes() for p in (HERE/"bridge.py",HERE/"submit.py")}
    if os.getenv("RIDE_P6_CANDIDATE_LOCK"):
        candidate=Path(os.environ["RIDE_P6_CANDIDATE_LOCK"]).resolve()
        raw=candidate.read_bytes()
        descriptor=json.loads(raw)
        wheel=descriptor["wheel"]
        if Path(wheel).name!=wheel or not wheel.startswith("vllm_hust_thunderagent_controller-") or not wheel.endswith(".whl"):
            raise ValueError("unexpected Request Mod wheel identity")
        data=(candidate.parent/wheel).read_bytes()
        if hashlib.sha256(data).hexdigest()!=descriptor["sha256"] or descriptor["metrics_type"]!="ray-serve-vllm":
            raise ValueError("Request Mod wheel or telemetry ABI differs")
        if "version" not in descriptor:
            import email
            import zipfile
            sources=descriptor["source_sha256"]
            if descriptor.get("geometry_source")!="engine-init-record" or descriptor["engine_sampler"]!="replica-registry":
                raise ValueError("unknown official Request capability profile")
            with zipfile.ZipFile(io.BytesIO(data)) as bundle:
                metadata,=[p for p in bundle.namelist() if p.endswith(".dist-info/METADATA")]
                package=email.message_from_bytes(bundle.read(metadata))
                public_files={
                    "ride_membership.py":"ride_managed/membership.py",
                    "stateless_routing.py":"serving/stateless_routing.py",
                    "requests.py":"serving/requests.py",
                    "request_id.py":"serving/request_id.py",
                    "upstream.py":"ride_managed/upstream.py",
                    "sse_terminal.py":"serving/sse_terminal.py",
                    "identity.py":"observability/identity.py",
                    "request_id.py":"serving/request_id.py",
                    "upstream.py":"ride_managed/upstream.py",
                    "ray_metrics.py":"ride_managed/ray_metrics.py",
                    "geometry.py":"ride_managed/geometry.py",
                    "geometry_server.py":"ride_managed/geometry_server.py",
                }
                for name,expected in sources.items():
                    path="thunderagent_controller_mod/"+public_files[name]
                    if hashlib.sha256(bundle.read(path)).hexdigest()!=expected:
                        raise ValueError("official module digest differs: "+name)
            files["official-request-lock.json"]=raw
            # The public identity has always named ride_managed/upstream.py
            # ride_managed_original.py. Preserve the official descriptor bytes above.
            if "upstream.py" in sources:
                descriptor["source_sha256"]={"ride_managed_original.py" if n=="upstream.py" else n:d for n,d in sources.items()}
            descriptor.update(version=package["Version"],official_lock_sha256=hashlib.sha256(raw).hexdigest(),
                              metrics_source_sha256=sources["ray_metrics.py"],geometry_server_sha256=sources["geometry_server.py"],
                              geometry_source_sha256=sources["geometry.py"],server_class="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer",
                              log_engine_metrics=False,disable_log_stats=False,verify_sse_termination="sse_terminal.py" in sources)
        if os.getenv("RIDE_P6_ENGINE_PROFILE"):
            requested=Path(os.environ["RIDE_P6_ENGINE_PROFILE"]).resolve()
            if requested not in {(HERE/n).resolve() for n in ("ascend-decode-graph.json","ascend-decode-graph7.json")}:
                raise ValueError("unexpected engine execution profile")
            profile_bytes=requested.read_bytes()
            profile=json.loads(profile_bytes)
            if (descriptor.get("official_lock_sha256")!=profile["parent_request_lock_sha256"] or
                profile["protocol_sha256"]!=hashlib.sha256((REPO/"production/serving/protocol.json").read_bytes()).hexdigest() or
                profile["engine_kwargs"]!={"enforce_eager":False,"compilation_config":{"cudagraph_mode":"FULL_DECODE_ONLY"}}):
                raise ValueError("engine profile is not bound to this candidate and workload")
            descriptor["engine_profile"]=profile
            files["engine-profile.json"]=profile_bytes
        if "official_lock_sha256" in descriptor:
            raw=(json.dumps(descriptor,indent=2,sort_keys=True)+"\n").encode()
        files.update({"p6-candidate.json":raw,wheel:data})
    for name,path in (extra or {}).items():
        if Path(name).name!=name or name in files:raise ValueError("invalid extra capsule item")
        files[name]=path.read_bytes()
    for directory in (REPO/"production/serving",REPO/"benchmarks/v01"):
        for p in directory.iterdir():
            if p.suffix in (".py",".json") and not p.name.startswith("test") and p.name!="historical.json":
                files[str(p.relative_to(REPO))]=p.read_bytes()
    pods=json.loads(call([*K,"get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"],capture_output=True).stdout)
    slim=[]
    for p in pods["items"]:
        if p["metadata"].get("deletionTimestamp"):continue
        owner,=[r for r in p["metadata"]["ownerReferences"] if r.get("controller")]
        if owner['uid']!="d78af184-4292-470a-91a7-1b631a1de800" or p["status"]["phase"]!="Running":
            raise ValueError("wrong workspace pod")
        slim.append(dict(metadata={k:p["metadata"][k] for k in ("name","uid","namespace")},
                         spec={"nodeName":p["spec"]["nodeName"],"containers":[{"name":c["name"],"resources":{"limits":c.get("resources",{}).get("limits",{})}} for c in p["spec"]["containers"]]},
                         status={k:p["status"][k] for k in ("podIP","phase")}))
    head,=[p["metadata"]["name"] for p in slim if "-head-" in p["metadata"]["name"]]
    if len(slim)!=4 or len({p["spec"]["nodeName"] for p in slim})!=2:raise ValueError("two-host four-device scope required")
    files["npu-pods.json"]=json.dumps({"items":sorted(slim,key=lambda p:p["metadata"]["name"])},sort_keys=True).encode()
    lock={k:hashlib.sha256(v).hexdigest() for k,v in files.items()}
    files["capsule.json"]=json.dumps(lock,sort_keys=True).encode()
    digest=hashlib.sha256(files["capsule.json"]).hexdigest()
    data=io.BytesIO()
    with tarfile.open(fileobj=data,mode="w:gz") as out:
        for k,v in files.items():
            item=tarfile.TarInfo(k);item.mode=0o600;item.size=len(v);out.addfile(item,io.BytesIO(v))
    return head,digest,data.getvalue()


def install(extra=None):
    head,digest,tar=collect(extra)
    target=DEPLOY+"/p6-capsules/"+digest
    installer="""import os,sys,tarfile,io,json,hashlib
from pathlib import Path
os.umask(0o077)
out=Path(sys.argv[1]);out.mkdir(mode=0o700,parents=True,exist_ok=True)
if out.is_symlink() or out.stat().st_uid!=os.getuid() or out.stat().st_mode&0o077:raise ValueError('unowned capsule')
with tarfile.open(fileobj=io.BytesIO(sys.stdin.buffer.read()),mode='r:gz') as t:
    lock=t.extractfile('capsule.json').read()
    if hashlib.sha256(lock).hexdigest()!=out.name:raise ValueError('capsule mismatch')
    items=json.loads(lock)
    for name,sha in items.items():
        path=Path(name)
        if path.is_absolute() or '..' in path.parts:raise ValueError('unsafe file')
        data=t.extractfile(name).read()
        if hashlib.sha256(data).hexdigest()!=sha:raise ValueError('source mismatch')
        dest=out/path;dest.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        try:
            with dest.open('xb') as f:f.write(data)
        except FileExistsError:pass
        if dest.is_symlink() or dest.read_bytes()!=data:raise ValueError('existing capsule changed')
"""
    call([*K,"exec","-i",head,"-c","ray-head","--","python3","-c",installer,target],input=tar)
    return head,target


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("bind","verify","calibrate","freeze"))
    p.add_argument("--expected-run",required=True)
    p.add_argument("--operation",required=True)
    p.add_argument("--expected-binding")
    a=p.parse_args()
    head,target=install()
    cmd=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/submit.py",a.action,"--expected-run",a.expected_run,"--operation",a.operation]
    if a.expected_binding:cmd+=["--expected-binding",a.expected_binding]
    call(cmd)

if __name__=="__main__":main()
