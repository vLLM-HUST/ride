"""Record release bytes, per-distribution entry points and their source repositories."""
import hashlib,json,subprocess,zipfile
from pathlib import Path
d=Path(__file__).resolve().parent
repo=d.parents[1];previous=d.parent/"runs/v01-four-9455"
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def commit(root):return subprocess.check_output(["git","-C",str(root),"rev-parse","HEAD"],text=True).strip()
wheels={}
files=list((d/"wheels").glob("*.whl"))+list((previous/"wheels").glob("vllm_hust*"))
for p in files:
    with zipfile.ZipFile(p) as z:
        points=z.read(next(n for n in z.namelist() if n.endswith("entry_points.txt"))).decode()
    wheels[p.name]=dict(path=str(p.relative_to(repo)),sha256=sha(p),entry_points=points)
out=dict(release="RIDE v0.1 / Programmable Control Plane RC1",runtime="Ray 2.60.0",engine="vLLM 0.30.1rc1.dev535+gd2125ea68",
         model="/models/Qwen2.5-0.5B-Instruct",workspace="admin/myc-ride-v01-four",hardware="4 x RTX A6000",
         instance_source=commit(repo.parent/"instance-controller"),core_source=commit(repo),wheels=wheels,
         previous_dependency_lock=str((previous/"wheel-lock.json").relative_to(repo)),
         contract_sha256=sha(d/"contract.json"),request_plugin="vllm-hust-thunderagent-controller 0.1.5+ridev01.1")
(d/"release.json").write_text(json.dumps(out,indent=2)+"\n")
