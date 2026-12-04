"""Run inside the target environment; never import the model or accelerator runtime."""
import hashlib
from importlib import metadata
import json
import subprocess
from pathlib import Path
from packaging.requirements import Requirement

data={}
for package in ("ray","vllm","vllm-ascend"):
    dist=metadata.distribution(package)
    path=next(dist.locate_file(p) for p in dist.files if p.name=="METADATA" and p.parent.name.endswith(".dist-info"))
    selected=[]
    for raw in dist.requires or []:
        req=Requirement(raw)
        if req.name.lower() in ("fastapi","starlette","vllm") and (
                req.marker is None or any(req.marker.evaluate({"extra":e}) for e in ("serve","llm"))):
            selected.append(raw)
    data[package]=dict(version=dist.version,metadata_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),dependencies=selected)
for name in ("vllm","vllm-ascend"):
    root=Path("/vllm-workspace")/name
    data[name]["git"]=subprocess.check_output(["git","-C",str(root),"rev-parse","HEAD"],text=True).strip()
    if name=="vllm-ascend":
        data[name]["files"]={p:hashlib.sha256((root/p).read_bytes()).hexdigest() for p in ("requirements.txt","pyproject.toml","Dockerfile.openEuler")}
print(json.dumps(data,indent=2))
