"""Export an allowlisted set of receipts from a single maintenance model Job; keep incomplete evidence."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys

ADMISSION=("initial","queued","activate","generation","program-inspector","released","kv-reset","kv-restart",
           "failed-kv-inspector","restored-kv-inspector","unavailable-request-inspector","restored-request-inspector",
           "fixture/request-job","fixture/request-restarted-job","fixture/instance-job","fixture/kv-job","fixture/kv-restarted-job",
           "fixture/request-removed","fixture/kv-removed","fixture/instance-removed")
NATIVE=("intent","started","before","before-chat","rejected","after","after-chat","cleanup")


def collect(generation,scope,job):
    check=bool(re.fullmatch(r"ride-9460-private-[0-9a-f]{12}",generation) and re.fullmatch(r"prod-[0-9a-f]{16}",scope)
               and re.fullmatch(r"ride-model-admin-myc-ride-prod-260-[0-9a-f]+-[0-9a-f]+",job))
    if not check:raise ValueError("invalid bound input")
    root=Path("/workspace/home/ride-production-260/mixed-study")/generation/scope
    ready=json.loads((root/scope/"ready.json").read_bytes())
    if (ready["run"],ready["private_run"],ready["job"])!=(scope,generation,job):
        raise ValueError("unexpected maintenance campaign")
    report=dict(private_run=generation,scope=scope,model_job=job,application=ready["application"],sha256={},raw={},missing=[])
    for group,names in (("single-program",ADMISSION),("native-writer",NATIVE)):
        for name in names:
            relative=group+"/"+name+".json"
            file=root/"study"/relative
            if file.exists():
                if file.is_symlink() or not file.resolve().is_relative_to(root/"study") or file.stat().st_size>1_000_000:
                    raise ValueError("unexpected receipt source or size")
                raw=file.read_bytes();report["sha256"][relative]=hashlib.sha256(raw).hexdigest()
                report["raw"][relative]=raw.decode()
            else:report["missing"].append(relative)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("generation");p.add_argument("scope");p.add_argument("model_job")
    p.add_argument("--output",type=Path,required=True);args=p.parse_args()
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"control"))
    from operate import invoke,KUBE
    pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    head,=[i["metadata"]["name"] for i in pods["items"] if i["status"]["phase"]=="Running"]
    data=json.loads(invoke(KUBE+["exec","-i",head,"-c","ray-head","--","python","-","--worker",args.generation,args.scope,args.model_job],
                           Path(__file__).read_bytes()).stdout)
    args.output.mkdir(parents=True,exist_ok=True)
    if args.output.is_symlink() or args.output.stat().st_uid!=os.getuid():
        raise ValueError("unexpected local export directory")
    raw_files=data.pop("raw")
    for name in [*raw_files,"manifest.json"]:
        raw=(raw_files[name] if name in raw_files else json.dumps(data,indent=2)+"\n").encode()
        if name in raw_files and hashlib.sha256(raw).hexdigest()!=data["sha256"][name]:
            raise ValueError("transport digest mismatch")
        dest=args.output/name
        if dest.is_symlink() or dest.parent.resolve()!=args.output.resolve()/Path(name).parent:
            raise ValueError("unexpected local artifact path")
        dest.parent.mkdir(parents=True,exist_ok=True)
        if dest.exists():
            if dest.read_bytes()!=raw:raise ValueError("refusing to replace a different receipt: "+name)
        else:
            with dest.open("xb") as stream:stream.write(raw)
    raise SystemExit(2 if data["missing"] else 0)


if __name__=="__main__":
    if sys.argv[1:2]==["--worker"]:print(json.dumps(collect(*sys.argv[2:])))
    else:main()
