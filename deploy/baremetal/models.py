"""Fetch an immutable Qwen snapshot. Check Git blob IDs or LFS SHA-256."""
import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import quote


def fetch(repo, revision, path):
    if not re.fullmatch(r"[\w.-]+/[\w.-]+",repo) or not re.fullmatch("[0-9a-f]{40}",revision):
        raise ValueError("Expected repository and immutable revision")
    path.mkdir(parents=True,exist_ok=True)
    curl=["curl","--fail","--location","--retry","3","--connect-timeout","10","--silent","--show-error"]
    base="https://huggingface.co/"
    meta=json.loads(subprocess.check_output(curl+[base+"api/models/"+repo+"/revision/"+revision+"?blobs=true"]))
    if meta["sha"]!=revision:raise ValueError("Snapshot revision mismatch")
    receipts={}
    for item in meta["siblings"]:
        name=item["rfilename"]
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+",name) or not (name.endswith((".safetensors",".json",".txt")) or name=="LICENSE"):
            continue
        size=item["size"]
        sha=item["lfs"]["sha256"] if "lfs" in item else item["blobId"]
        def valid(f):
            if not f.is_file() or f.stat().st_size!=size:return False
            h=hashlib.sha256() if "lfs" in item else hashlib.sha1(f"blob {size}\0".encode())
            with f.open("rb") as body:
                for block in iter(lambda:body.read(1<<20),b""):h.update(block)
            return h.hexdigest()==sha
        dest=path/name
        if not valid(dest):
            with tempfile.NamedTemporaryFile(dir=path,delete=False) as f:tmp=Path(f.name)
            try:
                subprocess.run(curl+["-o",str(tmp),base+repo+"/resolve/"+revision+"/"+quote(name)],check=True)
                if not valid(tmp):raise ValueError("Model checksum mismatch: "+name)
                os.replace(tmp,dest)
            finally:tmp.unlink(missing_ok=True)
        receipts[name]=sha
    if not any(n.endswith(".safetensors") for n in receipts) or "config.json" not in receipts:
        raise ValueError("Missing model weights or config")
    print(json.dumps({"repo":repo,"revision":revision,"files":receipts},indent=2))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("repo")
    parser.add_argument("revision")
    parser.add_argument("directory",type=Path)
    a=parser.parse_args()
    fetch(a.repo,a.revision,a.directory)
