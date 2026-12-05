"""Export scoped mixed-study evidence after an operation terminates, with per-file digest verification."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory

def writer(base,run,study,job):
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",run) or not re.fullmatch(r"prod-[a-f0-9]{16}",study):
        raise ValueError("Invalid generation or study ID")
    campaign=Path(base)/"mixed-study"/run/study
    metadata=json.loads((campaign/study/"ready.json").read_bytes())
    if (metadata["run"],metadata["private_run"],metadata["job"])!=(study,run,job):
        raise ValueError("Wrong mixed qualification")
    folder=campaign/"study"
    allowed=re.compile(r"(?:trace7(?:r2)?/(?:ready|fault-before|fault-ledger|interrupted-stream|recovery|ledger-observed)\.json|trace7(?:r2)?/fixture/(?:instance|kv|request)-(?:job|removed)\.json|cancel-waiting/(?:(?:before|transition|queued|after|scale-up|scale-down)\.json|(?:placement|restored)\.jsonl)|handoff/(?:mixed-target|coverage)\.json|handoff/(?:capacity|requests|latencies|telemetry|placement)\.jsonl|handoff/fixture/(?:request|precheck|kv|instance)-(?:job|removed)\.json|mixed(?:-target|-plan)?\.jsonl?|mixed-cal-[0-9]+/(?:trace\.jsonl|before\.json|after\.json|mixed-target\.json|traffic/(?:run\.json|requests\.jsonl|programs\.jsonl))|mixed-run/(?:effects\.jsonl|dynamic-audit\.json|traffic/(?:run\.json|requests\.jsonl|programs\.jsonl))|fixture/(?:(?:instance|request|kv|precheck)-(?:job|removed|restarted-job)|precheck-(?:(?:restarted-)?(?:gauge|accounting|health|chat|program|generations)|program-drain|release-order|cancel-result|cancel-removed|earlier-stop|failure)|request-initial-state)\.json)")
    digests={}
    with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz") as tar:
        candidates=[(source, source.relative_to(folder).as_posix(),folder) for source in sorted(folder.rglob("*"))
                    if allowed.fullmatch(source.relative_to(folder).as_posix())]
        model_results=campaign/study/"results"
        probe=model_results/"cancel-probe/events.jsonl"
        if probe.is_file():candidates.append((probe,"cancel-probe/events.jsonl",model_results))
        for source,name,source_root in candidates:
            if not source.is_file() or source.is_symlink() or source.resolve()!=source_root.resolve()/name:
                raise ValueError("Unexpected evidence file")
            info=source.stat()
            with source.open("rb") as f:
                digest=hashlib.file_digest(f,"sha256").hexdigest();f.seek(0)
                header=tarfile.TarInfo(name);header.size=info.st_size;header.mode=0o600
                tar.addfile(header,f)
            final=source.stat()
            if (info.st_size,info.st_mtime_ns)!=(final.st_size,final.st_mtime_ns):
                raise ValueError("Evidence changed while exporting")
            digests[name]=digest
        if not digests:raise ValueError("No completed artifacts to export")
        b=json.dumps(dict(run=run,study=study,model_job=job,sha256=digests),sort_keys=True).encode()
        header=tarfile.TarInfo("manifest.json");header.size=len(b);tar.addfile(header,io.BytesIO(b))

def main():
    from operate import BASE, KUBE, SSH, invoke
    p=argparse.ArgumentParser(description=__doc__)
    for n in ("run","study","model-job"):p.add_argument("--"+n,required=True)
    p.add_argument("out",type=Path);a=p.parse_args()
    if a.out.exists():raise ValueError("Refusing to replace an existing export")
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)["items"]
    head,=[i["metadata"]["name"] for i in pods if i["status"]["phase"]=="Running" and not i["metadata"].get("deletionTimestamp")]
    cmd=KUBE+["exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-","--worker",BASE,a.run,a.study,a.model_job]
    with TemporaryDirectory(dir=a.out.parent) as tmp:
        path=Path(tmp);tgz=path/"evidence.tgz";dest=path/"verified";dest.mkdir()
        with tgz.open("wb") as stream:
            subprocess.run([*SSH,shlex.join(cmd)],input=Path(__file__).read_bytes(),stdout=stream,check=True)
        observed={}
        with tarfile.open(tgz) as tar:
            for item in tar:
                name=item.name;local=dest/name
                if not item.isfile() or Path(name).is_absolute() or ".." in Path(name).parts:raise ValueError("Unsafe archive path")
                local.parent.mkdir(parents=True,exist_ok=True)
                digest=hashlib.sha256()
                with local.open("xb") as f,tar.extractfile(item) as content:
                    for chunk in iter(lambda:content.read(1<<20),b""):digest.update(chunk);f.write(chunk)
                if name!="manifest.json":observed[name]=digest.hexdigest()
        m=json.loads((dest/"manifest.json").read_bytes())
        if (m["run"],m["study"],m["model_job"],m["sha256"])!=(a.run,a.study,a.model_job,observed):
            raise ValueError("Export identity or digest differs")
        dest.rename(a.out)
    print(json.dumps(dict(path=str(a.out),files=len(observed),study=a.study)))

if __name__=="__main__":
    if sys.argv[1:2]==["--worker"]:writer(*sys.argv[2:])
    else:main()
