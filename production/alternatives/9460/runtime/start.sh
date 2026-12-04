#!/usr/bin/env bash
set -euo pipefail
base=/workspace/home/ride-production-260
export BASE="$base"
umask 077
case "$(hostname)" in ray-admin-myc-ride-prod-260-head-*) ;; *) exit 17;; esac
test -x "$base/venv/bin/python"
exec 9>"$base/operator.lock"
flock -n 9
python3 - <<'PYM'
from ray.job_submission import JobSubmissionClient
import ray
if ray.__version__!="2.48.0":raise ValueError("Use the platform Python to check release ownership")
jobs=JobSubmissionClient("http://127.0.0.1:8265").list_jobs()
if any(j.submission_id and j.submission_id.startswith("ride-9460-private-") and j.status.value in ("RUNNING","PENDING") for j in jobs):
    raise ValueError("Private release is already running; cannot modify its venv")
PYM
"$base/venv/bin/python" - <<'PY'
from pathlib import Path
import hashlib, os, sysconfig, importlib.metadata as md, json, subprocess, sys, shutil
root=Path(os.environ["BASE"])
assert md.version("ray")=="2.60.0"
assert md.version("vllm").split("+")[0]=="0.23.0"
art=root/"artifacts"; expected=json.loads((art/"hashes.json").read_text())
for f,sha in expected.items():
    assert Path(f).name==f and hashlib.sha256((art/f).read_bytes()).hexdigest()==sha,f
subprocess.run([sys.executable,"-m","pip","--disable-pip-version-check","install","--no-index","--no-deps",*[str(art/f) for f in expected]],check=True)
# The shipped Ascend/vLLM 0.23 stack needs its image's FastAPI class-route serialization behavior.
# The replacement is restricted to the stopped private venv. The platform image stays untouched.
compatible={"fastapi":"0.123.10","starlette":"0.50.0"}
for name,expected_version in compatible.items():
    current=md.distribution(name)
    if current.version==expected_version:continue
    if root/"venv" not in Path(current.locate_file("")).resolve().parents:
        raise ValueError("Cannot retire an HTTP distribution from the platform image")
    subprocess.run([sys.executable,"-m","pip","--disable-pip-version-check","uninstall","-y",name],check=True)
subprocess.run([sys.executable,"-c","import fastapi,starlette;assert (fastapi.__version__,starlette.__version__)==('0.123.10','0.50.0');print('HTTP_COMPAT',fastapi.__version__,starlette.__version__)"],check=True)
pure=Path(sysconfig.get_path("purelib"))
if root not in pure.resolve().parents:raise ValueError("Can only install log guard in the scoped venv")
shutil.copyfile(art/"ride9460_env_logging.py",pure/"ride9460_env_logging.py")
(pure/"000-ride9460-envlog.pth").write_text("import ride9460_env_logging\n")
subprocess.run([sys.executable,str(art/"guard_probe.py"),"--guarded"],check=True)
module=pure/"ray/llm/_internal/serve/core/ingress/ingress.py"
if root not in module.resolve().parents:raise ValueError("Can only patch the isolated venv")
text=module.read_text()
old="async with timeout(timeout_duration):"; new="async with timeout(None if timeout_duration == -1 else timeout_duration):"
if old in text:
    assert text.count(old)==1
    text=text.replace(old,new)
    assert hashlib.sha256(text.encode()).hexdigest()=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
    module.write_text(text)
else:assert hashlib.sha256(text.encode()).hexdigest()=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
print("CANDIDATE",[(k,md.version(k)) for k in ("ray","ride-control-plane","ride-serve-kv-mod","ride-instance-controller","vllm-hust-thunderagent-controller")])
PY
base_python=$(command -v python3)
"$base_python" - <<'PY'
from pathlib import Path
import os,time,uuid,shlex,secrets,hashlib,json,ray
from ray.job_submission import JobSubmissionClient
root=Path(os.environ["BASE"])
assert ray.__version__=="2.48.0"
m=root/"management";m.mkdir(mode=0o700,exist_ok=True)
key=m/"ray.token"
previous=None
if key.exists():
    if key.is_symlink() or key.stat().st_uid!=os.getuid() or key.stat().st_mode&0o077:
        raise ValueError("Unsafe existing credential")
    previous=m/("retired-"+uuid.uuid4().hex+".token")
    os.link(key,previous)
fresh=m/("new-"+uuid.uuid4().hex)
with os.fdopen(os.open(fresh,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as f:f.write(secrets.token_hex(32))
fresh.replace(key)
jobs=JobSubmissionClient("http://127.0.0.1:8265")
existing=[j.submission_id for j in jobs.list_jobs() if j.submission_id and j.submission_id.startswith("ride-9460-private-") and j.status.value in ("RUNNING","PENDING")]
if existing:raise ValueError("Private release Job already live "+str(existing))
run="ride-9460-private-"+uuid.uuid4().hex[:12]
scope=root/"runs"/run;scope.mkdir(mode=0o700,parents=True)
topology=json.loads((root/"artifacts/topology.json").read_text())
if topology["raycluster"]!="ray-admin-myc-ride-prod-260" or len(topology["nodes"])!=4:raise ValueError("Invalid topology")
(scope/"topology.json").write_text(json.dumps(topology))
head=topology["head"]
src=root/"artifacts/driver.py"
driver=scope/"driver.py";driver.write_bytes(src.read_bytes())
command=shlex.join(["python3","-u",str(driver),run])
jobs.submit_job(submission_id=run,entrypoint=command,entrypoint_num_cpus=0)
record={"run":run,"scope":str(scope),"outer_job":run,"driver_sha256":hashlib.sha256(driver.read_bytes()).hexdigest(),"head":head,"gcs":head+":18379","dashboard":"http://127.0.0.1:18675","token_file":str(key),"superseded_token_file":str(previous) if previous else None,"python":str(root/"venv/bin/python"),"resource":"NPU","owner_resource":"ride9460"}
(root/"active.json").write_text(json.dumps(record,indent=2))
print("SUBMITTED",json.dumps(record))
PY
