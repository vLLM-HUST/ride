"""Follow this one release attempt and independently seal its first window and final archive."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from read_transport import retry
from operate import DEPLOY,HERE,K,call,install


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination",type=Path)
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--expected-runtime",required=True)
    args=parser.parse_args()
    dest=args.destination.resolve()
    dest.mkdir(mode=0o700,parents=True,exist_ok=True)
    head,source=retry(lambda:install({name:HERE/name for name in ("variant.py","supervisor.py","shape.py","first_window.py")}))
    prefix=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python"]
    common=["--expected-run",args.expected_run,"--expected-runtime",args.expected_runtime]
    previous=None
    with (dest/"observation.jsonl").open("a",buffering=1) as log:
        while True:
            try:
                result=call([*prefix,source+"/variant.py","status",*common],capture_output=True)
                row=json.loads(result.stdout)
            except (OSError,ValueError,subprocess.CalledProcessError) as error:
                row={"readback_error":type(error).__name__}
            if row!=previous:
                log.write(json.dumps(dict(observed=time.time(),**row))+"\n")
                previous=row
            matrix=row.get("matrix") or {}
            if row.get("status") in ("FAILED","STOPPED") or matrix.get("phase")=="ERROR" or matrix.get("status") in ("FAILED","STOPPED"):
                raise SystemExit("Recorded an unsuccessful Job. See the last observation.")
            if matrix.get("completed",0)>0:
                evidence=["--expected-run",args.expected_run,"--expected-binding",row["binding"],"--manifest-sha256",row["frozen_sha256"]]
                if not (dest/"first-window.json").is_file():
                    receipt=retry(lambda:json.loads(call([*prefix,source+"/first_window.py",*evidence],capture_output=True).stdout))
                    if receipt["binding"]!=row["binding"]:raise ValueError("first window belongs to a different campaign")
                    with (dest/"first-window.json").open("x") as fp:json.dump(receipt,fp,indent=2)
                if matrix["phase"] in ("FINISHED","FINISHED_WITH_NEGATIVE_RESULTS"):
                    subprocess.run([sys.executable,str(HERE/"collect_matrix.py"),str(dest/"archive"),*evidence],check=True)
                    return
            time.sleep(60)


if __name__=="__main__":
    os.umask(0o077)
    main()
