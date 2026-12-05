"""Verify a Request artifact descriptor before binding its SHA into a private Job."""
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile


def load(path, *, wheel_directory=None):
    path=Path(path)
    descriptor=json.loads(path.read_bytes())
    name=descriptor["wheel"]
    if Path(name).name!=name or not name.startswith("vllm_hust_thunderagent_controller-") or not name.endswith("-py3-none-any.whl"):
        raise ValueError("Unexpected Request wheel name")
    wheel=(path.parent if wheel_directory is None else Path(wheel_directory))/name
    if hashlib.sha256(wheel.read_bytes()).hexdigest()!=descriptor["sha256"] or descriptor["engine_sampler"]!="replica-registry":
        raise ValueError("Request artifact or sampler differs from the candidate descriptor")
    with ZipFile(wheel) as package:
        for name,pin in descriptor["source_sha256"].items():
            if name=="ride_membership.py":
                paths=["thunderagent_controller_mod/ride_managed/membership.py"]
            else:
                paths=[n for n in package.namelist() if Path(n).name==name and n.startswith("thunderagent_controller_mod/")]
            if not any(hashlib.sha256(package.read(n)).hexdigest()==pin for n in paths):
                raise ValueError("Request wheel differs from its candidate source lock: "+name)
    return descriptor,wheel
