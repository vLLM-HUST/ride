"""Read one live P4 attempt, export all public evidence, and unblock P6 on an audited negative."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from operate import DEPLOY,HERE,K,call,install


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("destination",type=Path)
    for name in ("expected-run","expected-runtime","attempt"):p.add_argument("--"+name,required=True)
    args=p.parse_args();out=args.destination
    out.mkdir(mode=0o700,parents=True,exist_ok=True)
    names=("p4.py","p4_traffic.py","p4_accept.py","p4_release.py","supervisor.py","shape.py","variant.py","devices.py")
    head,capsule=install({name:HERE/name for name in names})
    server=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python"]
    common=["--expected-run",args.expected_run,"--expected-runtime",args.expected_runtime,"--attempt",args.attempt]
    previous=None
    with (out/"observation.jsonl").open("a",buffering=1) as stream:
        while True:
            try:
                current=json.loads(call([*server,capsule+"/p4.py","status",*common],capture_output=True).stdout)
            except (OSError,ValueError,subprocess.CalledProcessError) as err:
                current={"readback_error":type(err).__name__}
            if current!=previous:
                stream.write(json.dumps(dict(observed=time.time(),**current))+"\n");previous=current
            if current.get("status") in ("FAILED","STOPPED","SUCCEEDED"):break
            time.sleep(60)
    data=call([*server,capsule+"/p4.py","export",*common],capture_output=True).stdout
    rows=json.loads(data)
    path=out/"original.json"
    if not path.exists():path.write_bytes(data)
    if path.read_bytes()!=data:raise ValueError("changed archive bytes; retain original")
    for name,row in rows.items():
        if Path(name).name!=name or not name.endswith(".json"):raise ValueError("unexpected raw evidence")
        dest=out/name
        if not dest.exists():dest.write_text(json.dumps(row,indent=2)+"\n")
    seal=hashlib.sha256(data).hexdigest()
    from p4_accept import audit
    try:verified=audit(out)
    except ValueError:
        if current["status"]!="FAILED":raise
        result=call([*server,capsule+"/p4_release.py",*common,"--archive-sha256",seal],capture_output=True)
        (out/"negative-release.json").write_bytes(result.stdout)
        return
    if current["status"]!="SUCCEEDED" or verified!=rows["audit.json"]:raise ValueError("executor and reviewer disagree")
    (out/"independent.json").write_text(json.dumps(dict(original_sha256=seal,audit=verified),indent=2)+"\n")


if __name__=="__main__":
    os.umask(0o077)
    main()
