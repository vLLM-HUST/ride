"""Operate a pinned production release on the authorized isolated 9455 workspace."""
import argparse
import base64
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import time
import uuid
import zlib

from installation import ROOT, CANDIDATE, digest, install, pinned, wheels
import zipfile

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(ROOT/"acceptance/framework-v01"))
import access
sys.path.insert(0,str(ROOT/"production/serving"))
from routing import cluster_environment


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value,ensure_ascii=True,sort_keys=True,separators=(",",":")).encode()


def candidate(lock_path=CANDIDATE,shape="dual"):
    lock=json.loads(lock_path.read_text())
    paths=wheels(lock)
    profile=json.loads((HERE/"profile.json").read_text())
    if shape not in ("dual","capacity","mixed","native"):raise ValueError("Unknown frozen model shape")
    if shape=="mixed":
        kv, = [p for p in paths if p.name.startswith("ride_serve_kv_mod-")]
        with zipfile.ZipFile(kv) as archive:
            if "ride_serve_kv/guarded_server.py" not in archive.namelist():
                raise ValueError("Mixed qualification requires a locked guarded KV backend")
        paths.append(pinned("production/review/dist/ride_readiness_history_mod-0.1.0-py3-none-any.whl",
                            "246a5ec9873f06a94ea54d9e8744ca2c02e87fc2b2ffcf0387102dfaf5d6d5e3"))
    profile["shape"]=shape
    profile["routing_env"]=cluster_environment({},"single-ingress" if shape in ("capacity","native") else "ray-default")
    profile["routing_source_sha256"]=digest(ROOT/"production/serving/routing.py")
    if shape in ("capacity","native"):
        profile["models"]={"qwen-0.5b":profile["models"]["qwen-0.5b"]}
    prior=json.loads((access.prior/"wheel-lock.json").read_text())
    wheel_hashes={name:value for name,value in prior.items() if not name.startswith(("ride_control_plane-","ride_instance_controller-","ride_serve_kv_mod-","ride_queue_activation_example-","vllm_hust_thunderagent_controller-"))}
    wheel_hashes.update({p.name:digest(p) for p in paths})
    profile.update(wheels=wheel_hashes,core_sha256=lock["sha256"],core_version=lock["version"],
                   tree=lock["source_commit"],production_policies=[])
    roots=[ROOT/"production/serving",ROOT/"production/operations",ROOT/"benchmarks/v01"]
    files={str(p.relative_to(ROOT)):p.read_text() for directory in roots for p in directory.iterdir()
           if p.suffix in (".py",".json") and not p.name.startswith("test") and p.name!="historical.json"}
    for p in [HERE/"check_bridge.py",HERE/"native.py",HERE/"retire_addon.py",HERE/"generation_export.py",ROOT/"production/review/developer_accept.py",ROOT/"production/review/uninstall_check.py"]:
        files[str(p.relative_to(ROOT))]=p.read_text()
    profile["check_files"]={k:sha(v.encode()) for k,v in files.items()}
    return dict(checks=files,profile=profile,member=(HERE/"member.py").read_text(),
                driver=(HERE/"outer.py").read_text(),embedded={p.name:base64.b64encode(p.read_bytes()).decode() for p in paths})


def launch_payload(run, release):
    if not re.fullmatch("prod-[a-f0-9]{16}",run):raise ValueError("Invalid run identity")
    return (release["driver"]+"\nlaunch("+",".join(repr(v) for v in (
        release["profile"],release["embedded"],release["member"],release["checks"],run))+")\n").encode()


def code_for(run, release):
    payload=zlib.compress(launch_payload(run,release))
    key=sha(payload)
    folder=Path(release["profile"]["shared"])/"production"/("stage-"+key)
    return f"""import hashlib,zlib
from pathlib import Path
folder=Path({str(folder)!r})
raw=b''.join((folder/str(i)).read_bytes() for i in range({(len(payload)+24575)//24576}))
if hashlib.sha256(raw).hexdigest()!={key!r}:raise ValueError('Capsule staging digest mismatch')
exec(compile(zlib.decompress(raw),{run!r},'exec'))
"""


def stage(run,release):
    """Bound each Ray Job entrypoint below Linux's per-argument exec limit."""
    raw=zlib.compress(launch_payload(run,release))
    key=sha(raw)
    folder=Path(release["profile"]["shared"])/"production"/("stage-"+key)
    for number,offset in enumerate(range(0,len(raw),24576)):
        piece=raw[offset:offset+24576]
        code=f"""import os,base64,tempfile
from pathlib import Path
folder=Path({str(folder)!r})
for d in [folder.parent,folder]:
    d.mkdir(mode=0o700,exist_ok=True)
    if d.is_symlink() or d.stat().st_uid!=os.getuid() or d.stat().st_mode&0o077:raise ValueError('Unsafe staging directory')
raw=base64.b64decode({base64.b64encode(piece).decode()!r})
path=folder/{str(number)!r}
with tempfile.NamedTemporaryFile(dir=folder) as f:
    f.write(raw);f.flush();os.fsync(f.fileno())
    try:os.link(f.name,path)
    except FileExistsError:pass
if path.read_bytes()!=raw:raise ValueError('Stage conflict')
"""
        job="ride-stage-"+run+"-"+str(number)
        row=owned_job(job,code,True)
        end=time.monotonic()+180
        while row["status"] in ("PENDING","RUNNING"):
            if time.monotonic()>end:raise TimeoutError("Stage pending: "+job)
            time.sleep(1)
            row=fetch_job(job)
        if row["status"]!="SUCCEEDED":raise RuntimeError("Failed capsule stage: "+job)

def save(path,obj):
    with tempfile.NamedTemporaryFile(mode="wb",dir=path.parent,delete=False) as f:
        tmp=Path(f.name)
        try:
            f.write(canonical(obj)+b"\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    tmp.replace(path)
    fd=os.open(str(path.parent),os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)


class State:
    def __init__(self,root):
        self.root=root
        self.path=root/"state.json"
        self.row=json.loads(self.path.read_text()) if self.path.exists() else dict(current=None,previous=None,pending=None)

    def seal(self,release):
        lock=json.loads((self.root/"model-lock.json").read_text())
        profile=release["profile"]
        rows=lock["workers"]
        if lock["session"]!=profile["session"] or lock["nodes"]!=profile["nodes"] or {r["ip"] for r in rows}!=set(profile["nodes"]):
            raise ValueError("Model lock workspace or node binding changed")
        for name,model in profile["models"].items():
            first=rows[0]["models"][name]
            if any(r["models"][name]!=first for r in rows) or first["files"]["config.json"]["sha256"]!=model["config_sha256"]:
                raise ValueError("Model lock changed")
            if not re.fullmatch("[a-f0-9]{64}",first["sha256"]):raise ValueError("Invalid model tree hash")
            model["tree_sha256"]=first["sha256"]
        if not self.row.get("campaign"):
            self.row["campaign"]="campaign-"+uuid.uuid4().hex
        profile["campaign"]=self.row["campaign"]

    def reserve(self,action,release=None,expected=None):
        if self.row["pending"]:raise RuntimeError("A prior operation must be resumed")
        current=self.row["current"]
        if action=="deploy":
            if current:raise ValueError("Service already active")
        elif not current or current["run"]!=expected:
            raise ValueError("Expected current run ID differs")
        if release:
            self.seal(release)
            raw=canonical(release)
            key=sha(raw)
            path=self.root/(key+".json")
            if not path.exists():save(path,release)
            if sha(canonical(json.loads(path.read_text())))!=key:raise ValueError("Stored capsule changed")
        elif action=="rollback":
            if not self.row["previous"]:raise ValueError("No prior release recorded")
            key=self.row["previous"]
        else:key=None
        if current and key:
            if current["capsule"]==key:raise ValueError("Identical release")
            old=self.release(current)["profile"]
            new=self.release(dict(capsule=key))["profile"]
            if action=="switch" and (old["shape"]==new["shape"] or {k:v for k,v in old["wheels"].items() if not k.startswith("ride_readiness_history_mod-")}!={k:v for k,v in new["wheels"].items() if not k.startswith("ride_readiness_history_mod-")}):
                raise ValueError("Maintenance profile switch requires another shape on the identical wheel lock")
            if action=="upgrade" and old["wheels"]==new["wheels"]:
                raise ValueError("Upgrade requires a distinct package lock")
            for field in ("workspace_id","session","nodes","shared","application"):
                if old[field]!=new[field]:raise ValueError("Release target changed")
        target=dict(run="prod-"+uuid.uuid4().hex[:16],capsule=key) if key else None
        self.row["pending"]=dict(action=action,old=current,target=target,phase="remove" if current else "deploy")
        save(self.path,self.row)

    def release(self,record):
        key=record["capsule"]
        if not re.fullmatch("[a-f0-9]{64}",key):raise ValueError("Invalid capsule")
        data=json.loads((self.root/(key+".json")).read_text())
        if sha(canonical(data))!=key:raise ValueError("Release capsule digest mismatch")
        return data


def fetch_job(name):
    try:return access.api("/api/jobs/"+name)
    except RuntimeError as err:
        if "exit 22:" in str(err) and "404" in str(err):return None
        raise


def owned_job(name,source,submit_if_absent=False):
    row=fetch_job(name)
    if row is None and submit_if_absent:
        access.submit(name,source)
        row=fetch_job(name)
    if row is None or row.get("submission_id")!=name or row.get("entrypoint")!=access.lifecycle.entrypoint(name,source):
        raise ValueError("Owned Ray Job identity/entrypoint mismatch")
    return row


def check_platform(profile):
    version=access.api("/api/version")
    if version.get("session_name")!=profile["session"] or version.get("ray_version")!=profile["outer_ray"]:
        raise ValueError("Approved workspace Ray session changed")


def proof(run, profile, action, observed=None):
    """Request-independent probe, launched from a separate outer Ray Job pinned to the service head."""
    code=(HERE/"observer.py").read_text()+"\nprint('RIDE_RECEIPT '+json.dumps(observe("+",".join(
        repr(v) for v in (run,profile,action,observed))+"),sort_keys=True))\n"
    # A new read probe is independent of any previous sample, including errors.
    suffix=uuid.uuid4().hex[:12]
    name="ride-"+run+"-"+action+"-"+suffix
    owned_job(name,code,submit_if_absent=True)
    end=time.monotonic()+900
    while True:
        row=fetch_job(name)
        if row and row["status"] in ("FAILED","STOPPED","SUCCEEDED"):break
        if time.monotonic()>end:raise TimeoutError("Observer job pending; check "+name)
        time.sleep(3)
    if row["status"]!="SUCCEEDED":raise RuntimeError("Observer failed; inspect Ray Job "+name)
    logs=access.api("/api/jobs/"+name+"/logs")["logs"]
    data,=[json.loads(l[len("RIDE_RECEIPT "):]) for l in logs.splitlines() if l.startswith("RIDE_RECEIPT ")]
    return dict(observer=name,observed=data)


def sentinel(run,action):
    name="ride-independent-witness-"+run
    code="import time\nprint('unrelated outer CPU job',flush=True)\nwhile True:time.sleep(30)\n"
    if action=="stop":
        row=owned_job(name,code)
        if row["status"]=="RUNNING":access.api("/api/jobs/"+name+"/stop",{})
        elif row["status"]!="STOPPED":raise ValueError("Unexpected witness state")
        return name
    row=owned_job(name,code,submit_if_absent=action=="start")
    deadline=time.monotonic()+75
    while row["status"]=="PENDING" and time.monotonic()<deadline:
        time.sleep(1)
        row=owned_job(name,code)
    if row["status"]!="RUNNING":raise ValueError("Independent outer Ray Job is not live")
    return name


def recover(state,expected_run):
    """Recover from a failed replacement after the old release was removed."""
    op=state.row["pending"]
    if not op or op["phase"]!="deploy" or not op["target"] or op["target"]["run"]!=expected_run:
        raise ValueError("Expected exact failed deployment generation")
    target=op["target"]
    release=state.release(target)
    check_platform(release["profile"])
    job=fetch_job("ride-"+expected_run)
    if job is not None:
        owned=owned_job("ride-"+expected_run,code_for(expected_run,release))
        if owned["status"] not in ("FAILED","STOPPED"):
            raise ValueError("Refusing to abandon a live or successful release")
    result=proof(expected_run,release["profile"],"vacant")
    save(state.root/(expected_run+"-failed-cleanup.json"),result)
    previous=state.row["previous"] if op["old"] is not None else None
    if previous is None:
        state.row["pending"]=None
        save(state.path,state.row)
        return
    op["target"]=dict(run="prod-"+uuid.uuid4().hex[:16],capsule=previous)
    op["action"]="rollback"
    save(state.path,state.row)
    transition(state)


def transition(state):
    pending=state.row["pending"]
    if not pending:raise RuntimeError("No pending operation")
    if pending["phase"]=="remove":
        old=pending["old"]
        release=state.release(old)
        profile=release["profile"]
        check_platform(profile)
        run=old["run"]
        name="ride-"+run
        source=code_for(run,release)
        job=owned_job(name,source)
        recorded=state.root/(run+"-removed.json")
        if not recorded.exists():
            sentinel(run,"start")
        if job["status"]=="RUNNING":
            proof(run,profile,"remove",old["receipt"]["observed"]["ready"])
        end=time.monotonic()+450
        while True:
            job=fetch_job(name)
            if job and job["status"] in ("SUCCEEDED","FAILED","STOPPED"):break
            if time.monotonic()>end:raise TimeoutError("Removal pending for "+name)
            time.sleep(3)
        if job["status"]!="SUCCEEDED":raise RuntimeError("Scoped removal did not complete: "+job["status"])
        result=proof(run,profile,"removed",old["receipt"]["observed"]["ready"])
        before=json.loads((state.root/(run+"-before.json")).read_text())["observed"]
        if before["physical"]!=result["observed"]["physical"]:
            raise ValueError("GPU UUID, compute PID or memory allocation differs from before deployment")
        if not recorded.exists():
            result["unrelated_outer_job_survived"]=sentinel(run,"check")
            save(recorded,result)
        sentinel(run,"stop")
        state.row["current"]=None
        state.row["previous"]=old["capsule"]
        pending["phase"]="deploy" if pending["target"] else "finished"
        save(state.path,state.row)
    if pending["phase"]=="deploy":
        target=pending["target"]
        release=state.release(target)
        profile=release["profile"]
        check_platform(profile)
        stage(target["run"],release)
        source=code_for(target["run"],release)
        name="ride-"+target["run"]
        baseline_path=state.root/(target["run"]+"-before.json")
        if not baseline_path.exists():save(baseline_path,proof(target["run"],profile,"vacant"))
        job=owned_job(name,source,submit_if_absent=True)
        if job["status"] in ("FAILED","STOPPED","SUCCEEDED"):raise RuntimeError("New service Job terminated: "+name)
        receipt=proof(target["run"],profile,"ready")
        target["receipt"]=receipt
        state.row["current"]=target
        save(state.root/(target["run"]+"-ready.json"),receipt)
    state.row["pending"]=None
    save(state.path,state.row)
    print(json.dumps(state.row,indent=2))


@contextlib.contextmanager
def state_dir(path):
    path.mkdir(mode=0o700,parents=True,exist_ok=True)
    if path.is_symlink() or path.stat().st_uid!=os.geteuid() or path.stat().st_mode&0o077:
        raise ValueError("Use an operator-owned private state directory (0700)")
    with (path/"operator.lock").open("a") as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield State(path)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["install","identify","plan","deploy","upgrade","switch","rollback","remove","resume","recover","status"])
    parser.add_argument("directory",type=Path)
    parser.add_argument("--expected-run")
    parser.add_argument("--shape",choices=("dual","capacity","mixed","native"),default="dual")
    parser.add_argument("--candidate-lock",type=Path,default=CANDIDATE)
    args=parser.parse_args()
    if args.action=="install":
        lock=json.loads(args.candidate_lock.read_text())
        print(json.dumps(install(args.directory,wheels(lock)),indent=2))
        return
    if args.action=="plan":
        release=candidate(args.candidate_lock,args.shape)
        print(json.dumps(dict(capsule=sha(canonical(release)),profile=release["profile"]),indent=2))
        return
    with state_dir(args.directory) as state:
        if args.action=="identify":
            from identify import identify
            identify(state)
            return
        if args.action=="recover":
            recover(state,args.expected_run)
            return
        if args.action=="status":
            data=state.row.copy()
            if data["current"]:
                active=data["current"]
                release=state.release(active)
                check_platform(release["profile"])
                job=owned_job("ride-"+active["run"],code_for(active["run"],release))
                data["live"]=dict(status=job["status"],receipt=proof(active["run"],release["profile"],"ready"))
            print(json.dumps(data,indent=2))
            return
        if args.action!="resume":
            release=candidate(args.candidate_lock,args.shape) if args.action in ("deploy","upgrade","switch") else None
            profile=release["profile"] if release else state.release(state.row["current"])["profile"]
            check_platform(profile)
            if args.action in ("remove","upgrade","switch","rollback"):
                active=state.row["current"]
                if not active or args.expected_run!=active["run"]:raise ValueError("Expected current run ID differs")
                old=state.release(active)
                proof(active["run"],old["profile"],"can_remove",active["receipt"]["observed"]["ready"])
            state.reserve(args.action,release,args.expected_run)
        transition(state)


if __name__=="__main__":
    main()
