"""Create a wheel-and-source tar payload for the already allocated 9460 Coder workspace."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile

here=Path(__file__).resolve().parent
repo=here.parents[3]
sys.path.insert(0,str(repo/"production/deployment"))
from installation import wheels,digest

def main():
    source=json.loads((here/"sources.json").read_text())
    dists=wheels(json.loads((repo/"production/candidate-lock.json").read_text()))
    with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz") as bundle:
        for item in dists:bundle.add(item,arcname=item.name,recursive=False)
        for name in ("driver.py","attest.py","audit_credentials.py","confirm_model.py","status.py","start.sh","stop.py","sources.json","ride9460_env_logging.py","guard_probe.py","package-inventory.json","prepare.sh"):
            bundle.add(here/name,arcname=name,recursive=False)
        for name,h in source["hashes"].items():
            entry=here/"compat"/name
            if digest(entry)!=h:raise ValueError("Original 9450 source digest differs")
            bundle.add(entry,arcname="compat/"+name,recursive=False)
        raw=json.dumps({p.name:digest(p) for p in dists}).encode()
        info=tarfile.TarInfo("hashes.json");info.mode=0o600;info.size=len(raw)
        bundle.addfile(info,io.BytesIO(raw))

if __name__=="__main__":main()
