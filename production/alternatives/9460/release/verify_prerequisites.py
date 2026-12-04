"""Read the actual 9460 baseline dependency files and staged v6 source before maintenance."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import zipfile


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file,"sha256").hexdigest()


def installed(run,pins,request,installed_files):
    import importlib.metadata as metadata
    from packaging.utils import parse_wheel_filename
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_bytes())
    if run!=active["run"] or Path(sys.prefix)!=base/"venv":
        raise ValueError("wrong active generation or interpreter")
    results={"run":run,"baseline":{},"candidate":{}}
    overlay=base/"control/request-overlays"/request["sha256"]
    for label,wheels in pins.items():
        for filename,expected in wheels.items():
            if filename==request["wheel"] and label=="candidate":
                dist,=[d for d in metadata.distributions(path=[str(overlay)]) if
                       d.metadata["Name"].lower().replace("_","-")=="vllm-hust-thunderagent-controller"]
                for name,value in request["source_sha256"].items():
                    member="membership.py" if name=="ride_membership.py" else name
                    entries=[p for p in dist.files if p.name==member and str(p).startswith("thunderagent_controller_mod/")]
                    if not any(sha(dist.locate_file(p))==value for p in entries):
                        raise ValueError("Request overlay source differs: "+name)
                if any(sha(dist.locate_file(file))!=digest for file,digest in installed_files.items()):
                    raise ValueError("candidate overlay contains a different source or distribution metadata file")
                results["request_overlay"]=dict(distribution=dist.metadata["Name"],version=dist.version,
                                                observed_source_files=len(request["source_sha256"]),installed_members=len(installed_files))
            elif filename.startswith(("ride_runtime_observer-","ride_readiness_history_mod-")):
                if not any(sha(p)==expected for p in (base/"control/releases").glob("*/wheels/"+filename)):
                    raise ValueError("no management capsule contains "+filename)
                results[label][filename]=dict(sha256=expected,source="isolated management capsule")
            else:
                archive=base/"artifacts"/filename
                name,version,_,_=parse_wheel_filename(filename)
                dist=metadata.distribution(name)
                if sha(archive)!=expected or dist.version!=str(version):
                    raise ValueError("wheel or distribution differs: "+filename)
                with zipfile.ZipFile(archive) as wheel:
                    members=[p for p in wheel.namelist() if p.endswith((".py",".dist-info/METADATA",".dist-info/entry_points.txt"))]
                    if any(Path(dist.locate_file(p)).read_bytes()!=wheel.read(p) for p in members):
                        raise ValueError("installed files differ: "+filename)
                results[label][filename]=dict(sha256=expected,version=dist.version,installed_members=len(members))
    return results


if __name__=="__main__":
    if sys.argv[1]=="--inside":
        print(json.dumps(installed(sys.argv[2],json.loads(sys.argv[3]),json.loads(sys.argv[4]),json.loads(sys.argv[5])),indent=2))
    else:
        from lifecycle import HERE,REPO,artifacts,read,BASE,KUBE,invoke
        cli=argparse.ArgumentParser(description=__doc__);cli.add_argument("--expected-run",required=True);args=cli.parse_args()
        lock,versions=artifacts("v6")
        request=read(REPO/versions["candidate"]["request_descriptor"])
        wheel=(REPO/versions["candidate"]["request_descriptor"]).with_name(request["wheel"])
        require_hash=hashlib.sha256(wheel.read_bytes()).hexdigest()
        if require_hash!=request["sha256"]:raise ValueError("unexpected local Request wheel")
        with zipfile.ZipFile(wheel) as package:
            members={n:hashlib.sha256(package.read(n)).hexdigest() for n in package.namelist()
                     if n.endswith((".py",".dist-info/METADATA",".dist-info/entry_points.txt"))}
        pins={name:v["wheels"] for name,v in versions.items()}
        pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
        head,=[p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")]
        cmd=KUBE+["exec","-i",head,"-c","ray-head","--","env","PYTHONDONTWRITEBYTECODE=1",BASE+"/venv/bin/python","-",
                  "--inside",args.expected_run,json.dumps(pins),json.dumps(request),json.dumps(members)]
        data=invoke(cmd,Path(__file__).read_bytes())
        result=json.loads(data.stdout);result["release_lock_sha256"]=lock
        print(json.dumps(result,indent=2))
