"""Archive the actual calibration access and seal as their native .7 stages occur."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from read_transport import retry
from operate import DEPLOY,HERE,K,REPO,call,install
from publish_graph7 import GEN,LOCK,OUT,RUNTIME


def observation():
    path=OUT/"observation/observation.jsonl"
    if not path.is_file():
        return {}
    for raw in reversed(path.read_text().splitlines()):
        try:
            row=json.loads(raw)
        except ValueError:
            continue
        if row.get("job") and not row.get("readback_error"):
            return row
    return {}


def main():
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    os.environ.update(RIDE_P6_CANDIDATE_LOCK=str(LOCK),RIDE_P6_ENGINE_PROFILE=str(HERE/"ascend-decode-graph7.json"))
    common=["--expected-run",GEN,"--expected-runtime",RUNTIME]
    while not (OUT/"handoff-published.json").is_file():
        time.sleep(15)
    def export(tool,dest,name,extra=()):
        raw=subprocess.check_output([sys.executable,str(HERE/tool),str(dest),*common,*extra])
        decoded=json.loads(raw)
        if name=="pilot-seal.json" and not decoded["complete"]:
            raise ValueError("graph probe incomplete")
        path=OUT/name
        if path.is_file() and json.loads(path.read_bytes()) != decoded:
            raise ValueError("changed evidence")
        if not path.is_file():
            with path.open("xb") as f:f.write(raw)
    while True:
        row=observation()
        if row.get("status") in {"FAILED","STOPPED"}:
            raise RuntimeError("candidate bootstrap ended early; inspect captured Job evidence")
        if row.get("binding") and not (OUT/"pilot-seal.json").exists():
            export("collect_graph_probe.py",OUT/"stock-graph-probe","pilot-seal.json")
        if row.get("binding") and row.get("matrix") and not (OUT/"calibration-access-finished.json").is_file():
            head,cap=retry(lambda:install({n:HERE/n for n in ("calibration_access.py","calibration_access_owner.py")}))
            command=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",cap+"/calibration_access_owner.py",
                     "start",*common,"--expected-binding",row["binding"]]
            status=retry(lambda:json.loads(call(command,capture_output=True).stdout))
            while status["exit_code"] is None:
                time.sleep(30)
                status=retry(lambda:json.loads(call(command,capture_output=True).stdout))
            if status["exit_code"]:raise RuntimeError("calibration access collector failed: "+str(status))
            (OUT/"calibration-access-finished.json").write_text(json.dumps(status)+"\n")
        if row.get("frozen_sha256"):
            export("collect_frozen.py",OUT/"frozen.json","freeze-receipt.json",["--manifest-sha256",row["frozen_sha256"]])
            return
        time.sleep(30)


if __name__=="__main__":
    os.umask(0o077)
    main()
