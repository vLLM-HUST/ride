"""Install the opt-in Request metrics repair on shared workspace PVC without mutating its running venv."""
import hashlib
import json
from pathlib import Path
from operate import BASE, KUBE, ROOT, invoke

import argparse
parser=argparse.ArgumentParser()
parser.add_argument("--engine-geometry",action="store_true")
parser.add_argument("--engine-sampler",action="store_true")
parser.add_argument("--candidate-lock",type=Path)
args=parser.parse_args()
LOCK="a2d95e8a9f7b575c4aa738b0a119646e6569888c3bed4fb996dac13c01b255c2"
version="0.1.5+ridev01.2"
if args.engine_geometry:
    LOCK="e34165e3f5a485ad45896c103c690ed8ef7195d773ca1c1759d28068aa1a5400"
    version="0.1.5+ridev01.3"
if args.engine_sampler:
    LOCK="f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"
    version="0.1.5+ridev01.4"
wheel=ROOT.parents[2]/"wheels"/("vllm_hust_thunderagent_controller-"+version+"-py3-none-any.whl")
if args.candidate_lock:
    from candidate import load
    descriptor,wheel=load(args.candidate_lock)
    LOCK=descriptor["sha256"]
    version=wheel.name.split("-")[1]
if hashlib.sha256(wheel.read_bytes()).hexdigest()!=LOCK:raise ValueError("Candidate package hash differs")
pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
head,=[p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")]
script="""
import fcntl,hashlib,importlib.metadata as md,json,os,shutil,subprocess,sys,tempfile,zipfile
from pathlib import Path
base=Path(sys.argv[1]);name=sys.argv[2];pin=sys.argv[3]
raw=sys.stdin.buffer.read()
if hashlib.sha256(raw).hexdigest()!=pin:raise ValueError("Package upload hash differs")
layers=base/"control/request-overlays";layers.mkdir(mode=0o700,parents=True,exist_ok=True)
layer=layers/pin
with (layers/"install.lock").open("a") as lock:
 fcntl.flock(lock,fcntl.LOCK_EX)
 if not layer.exists():
  with tempfile.TemporaryDirectory(dir=layers) as t:
   tmp=Path(t);archive=tmp/name;archive.write_bytes(raw)
   target=tmp/"site"
   subprocess.run([sys.executable,"-m","pip","--disable-pip-version-check","install","--no-deps","--no-index","--target",str(target),str(archive)],check=True,stdout=sys.stderr)
   target.rename(layer)
 import io
 with zipfile.ZipFile(io.BytesIO(raw)) as z:
  for n in z.namelist():
   if n.endswith((".py",".dist-info/METADATA",".dist-info/entry_points.txt")) and (layer/n).read_bytes()!=z.read(n):raise ValueError("Installed bytes differ: "+n)
 sys.path.insert(0,str(layer))
 from thunderagent_controller_mod.ride_managed.ray_metrics import RayServeMetricsClient
 from thunderagent_controller_mod.observability.identity import implementation_hashes
 assert md.version("vllm-hust-thunderagent-controller")==sys.argv[4]
 print(json.dumps(dict(overlay=str(layer),wheel=pin,version=md.version("vllm-hust-thunderagent-controller"),module_sha256=implementation_hashes()["ray_metrics.py"])))
"""
cmd=KUBE+["exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-c",script,BASE,wheel.name,LOCK,version]
result=invoke(cmd,wheel.read_bytes())
print(result.stdout.decode().strip().splitlines()[-1])
