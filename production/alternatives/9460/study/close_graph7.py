"""Close the sealed matrix and both stock controls, including a measured unbracketed result."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from operate import DEPLOY,HERE,K,call
from read_transport import lost,retry
from publish_graph7 import GEN,LOCK,OUT,RUNTIME


def main():
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    os.environ.update(RIDE_P6_CANDIDATE_LOCK=str(LOCK),RIDE_P6_ENGINE_PROFILE=str(HERE/"ascend-decode-graph7.json"))
    common=["--expected-run",GEN,"--expected-runtime",RUNTIME]
    def run(name,*args):
        return subprocess.check_output([sys.executable,str(HERE/name),*args],stderr=subprocess.PIPE)
    def save(path,data):
        if path.exists() and path.read_bytes()!=data:
            raise ValueError("receipt changed: "+path.name)
        if not path.is_file():
            with path.open("xb") as f:f.write(data)
    while not (OUT/"freeze-receipt.json").is_file():
        time.sleep(45)
    receipt=json.loads((OUT/"bootstrap-submit.json").read_bytes())
    seal=json.loads((OUT/"freeze-receipt.json").read_bytes())["sha256"]
    head,=[i["metadata"]["name"] for i in retry(lambda:json.loads(call([*K,"get","pods","-l",
        "ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"],capture_output=True).stdout))["items"]
        if not i["metadata"].get("deletionTimestamp") and any(o["uid"]=="d78af184-4292-470a-91a7-1b631a1de800" for o in i["metadata"]["ownerReferences"])]
    script=DEPLOY+"/p6-capsules/"+receipt["capsule"]+"/variant.py"
    while True:
        try:
            row=json.loads(call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",script,"status",*common],capture_output=True).stdout)
        except (subprocess.CalledProcessError,json.JSONDecodeError):
            time.sleep(90);continue
        matrix=row.get("matrix") or {}
        if row["job"]!=receipt["job"] or row.get("frozen_sha256")!=seal:
            raise ValueError("different job or seal")
        if matrix.get("phase")=="ERROR" and matrix.get("status")=="FAILED":
            if matrix.get("completed")!=324 or "capacity unbracketed" not in str(matrix.get("error")):
                raise ValueError("original failure requires investigation: "+str(matrix))
            try:
                data=run("operate_final_negative.py",*common,"--expected-binding",row["binding"],"--manifest-sha256",seal)
            except subprocess.CalledProcessError as error:
                # Only replay the affirmative transition if the live checkpoint still proves the original state.
                msg=(error.stderr or b"").lower()
                if not lost(error) and b"exit status 255" not in msg:raise
                time.sleep(30);continue
            save(OUT/"unbracketed-release.json",data)
        if matrix.get("phase") in {"FINISHED","FINISHED_WITH_NEGATIVE_RESULTS"}:
            break
        time.sleep(120)
    while not (OUT/"stock.tar.gz").is_file():
        time.sleep(60)
    if not (OUT/"observation/archive").exists():
        run("collect_matrix.py",str(OUT/"observation/archive"),"--expected-run",GEN,
            "--expected-binding",row["binding"],"--manifest-sha256",seal)
    # The independent mirror may still be receiving the final seven originals.
    manifest=json.loads((OUT/"frozen.json").read_bytes())
    expected={(group,k["key"],f) for group in ("primary","stock-proxy-0","stock-proxy-1") for k in manifest["jobs"]
              if group=="primary" or k["arm"]=="ray-default" for f in
              ("before.json","after.json","requests.jsonl","resources.jsonl","run.json","replica-access.json","npu-attestation.json")}
    journal=OUT/"window-originals/transfers.jsonl"
    while True:
        rows=journal.read_text().splitlines() if journal.is_file() else []
        try:actual={(r["group"],r["key"],r["file"]) for r in map(json.loads,rows)}
        except ValueError:actual=set()
        if expected<=actual:break
        time.sleep(60)
    if not (OUT/"final-service-owner.json").is_file():
        print(run("operate_graph_handoff.py",str(OUT)).decode(),flush=True)


if __name__=="__main__":
    os.umask(0o077)
    main()
