"""Start the .7 release workflow only when the P6 owner explicitly returns its exact handoff."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
STUDY = HERE.parent / "recovery/generation3/graph7"
EXPECTED = {"generation":"ride-9460-private-aaf2ac4617c8", "runtime":"42266440b61d43beb4ac4055c29e7197",
            "management_job":"ride-9460-control-dd35c4587df1fbcb2c0d"}


def accept(study):
    marker = study/"final-service-owner.json"
    if not marker.exists():
        return None
    def read(path):
        if path.is_symlink() or path.stat().st_uid != os.getuid():
            raise ValueError("unexpected local receipt owner")
        return path.read_bytes()
    confirmation=json.loads(read(marker))
    if confirmation["handoff_to"]!="serving" or confirmation["released"] is not True or any(
            confirmation[k]!=v for k,v in EXPECTED.items()):
        raise ValueError("wrong resource owner")
    digest=confirmation["final_handoff_sha256"]
    raw=read(study/"final-handoff.json")
    if not re.fullmatch("[a-f0-9]{64}",digest) or hashlib.sha256(raw).hexdigest()!=digest:
        raise ValueError("handoff changed after confirmation")
    if any(json.loads(raw)[k]!=v for k,v in EXPECTED.items()):
        raise ValueError("different generation")
    return digest


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait",action="store_true",help="Wait read-only for the delegated graph7 owner")
    args=parser.parse_args()
    while (digest:=accept(STUDY)) is None:
        if not args.wait:
            sys.exit("P6 still owns the four devices")
        time.sleep(20)
    subprocess.run([sys.executable,str(HERE/"final_service.py"),"--artifact-set","v7","--accept-handoff-sha256",digest],check=True)
