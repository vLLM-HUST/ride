"""Stage and run the frozen 9460 control capsule in the target head, through approved kubectl access."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import shlex
import subprocess
import tarfile

ROOT=Path(__file__).resolve().parent
BASE="/workspace/home/ride-production-260"
KUBE=["kubectl","-n","coder-workspaces"]
SSH=["ssh","-o","BatchMode=yes","-o","ConnectTimeout=8","npc-tohk-209"]


def invoke(args, raw=None):
    return subprocess.run(SSH+[shlex.join(args)],input=raw,check=True,capture_output=True)


def main():
    c=argparse.ArgumentParser(description=__doc__)
    c.add_argument("action",choices=["start","status","stop","stage"])
    c.add_argument("--expected-run",required=True)
    c.add_argument("--release",default="first",help="distinct management installation label")
    c.add_argument("--expected-management-job",help="exact existing management Job for reconciled retirement")
    args=c.parse_args()
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)
    names=[p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running"
           and p["metadata"]["name"].startswith("ray-admin-myc-ride-prod-260-head-")]
    if len(names)!=1:raise ValueError("Expected one live owned head")
    if args.expected_management_job:
        if args.action not in ("stop","status"):raise ValueError("Expected existing management Job for status or stop")
        result=invoke(KUBE+["exec","-i",names[0],"-c","ray-head","--",BASE+"/venv/bin/python","-",
                            args.expected_run,args.expected_management_job,args.action],(ROOT/"retire_control.py").read_bytes())
        print(result.stdout.decode(),end="")
        return
    files=[ROOT/"manage.py",ROOT/"retire_control.py",ROOT/"packages.json",next((ROOT/"wheels").glob("ride_runtime_observer-*.whl"))]
    third_party=ROOT.parents[2]/"review"/"dist"/"ride_readiness_history_mod-0.1.0-py3-none-any.whl"
    registry={str(f.relative_to(ROOT)):f for f in files}
    registry["wheels/"+third_party.name]=third_party
    pins=json.loads((ROOT/"packages.json").read_bytes())
    frozen=ROOT/"release-request.json"
    if frozen.is_file():
        from candidate import load
        expected=json.loads(frozen.read_bytes())
        source=ROOT.parents[2]/"wheels"/"9460-request-metrics6.json"
        descriptor,wheel=load(source)
        if descriptor!=expected or pins.get(wheel.name)!=descriptor["sha256"]:
            raise ValueError("Release Request wheel and management lock must agree")
        registry["wheels/"+wheel.name]=wheel
    manifest={name:hashlib.sha256(f.read_bytes()).hexdigest() for name,f in registry.items()}
    if manifest["wheels/"+third_party.name]!=pins[third_party.name]:raise ValueError("Third-party P8 wheel differs from lock")
    release=BASE+"/control/releases/"+hashlib.sha256(json.dumps(manifest,sort_keys=True).encode()).hexdigest()[:20]
    bundle=io.BytesIO()
    with tarfile.open(fileobj=bundle,mode="w:gz") as tar:
        for name,f in registry.items():tar.add(f,arcname=name)
    remote=KUBE+["exec","-i",names[0],"-c","ray-head","--"]
    script="""import fcntl,hashlib,json,os,subprocess,sys,tarfile,tempfile
from pathlib import Path
root=Path(sys.argv[1]);manifest=json.loads(sys.argv[2]);root.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
lock=(root.parent/'stage.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX)
if not root.exists():
    stage=Path(tempfile.mkdtemp(dir=root.parent))
    with tarfile.open(fileobj=sys.stdin.buffer,mode='r|gz') as archive:
        for member in archive:
            if member.name not in manifest or not member.isfile():raise ValueError('unexpected capsule member')
            dest=stage/member.name;dest.parent.mkdir(parents=True,exist_ok=True);dest.write_bytes(archive.extractfile(member).read())
    for n,h in manifest.items():
        if hashlib.sha256((stage/n).read_bytes()).hexdigest()!=h:raise ValueError('capsule mismatch')
    subprocess.run([sys.executable,'-m','pip','--disable-pip-version-check','install','--no-index','--no-deps','--target',str(stage/'plugins'),*map(str,sorted((stage/'wheels').glob('*.whl')))],check=True,stdout=sys.stderr)
    stage.rename(root)
for n,h in manifest.items():
    if hashlib.sha256((root/n).read_bytes()).hexdigest()!=h:raise ValueError('capsule mismatch')
"""
    try:
        if args.action in ("stage","start"):
            invoke(remote+[BASE+"/venv/bin/python","-c",script,release,json.dumps(manifest)],bundle.getvalue())
        if args.action=="stage":
            inspect="""import json,sys
from pathlib import Path
release=Path(sys.argv[1]);sys.path.insert(0,str(release))
import manage
print(json.dumps({"release":str(release),"installed_entry_points":manage.locked_install()}))
"""
            result=invoke(remote+["env","PYTHONPATH="+release+"/plugins",BASE+"/venv/bin/python","-c",inspect,release])
            print(result.stdout.decode(),end="")
            return
        result=invoke(remote+["env","PYTHONPATH="+release+"/plugins",BASE+"/venv/bin/python",release+"/manage.py",
                              args.action,"--expected-run",args.expected_run,"--release",args.release])
        print(result.stdout.decode(),end="")
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.stderr.decode(errors="replace"))


if __name__=="__main__":
    main()
