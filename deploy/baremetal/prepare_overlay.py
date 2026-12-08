"""Resolve the qualification wheel overlay by exact filename and published digest."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import subprocess
from pathlib import Path
import tempfile

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]


def fetch(row):
    filename,expected,target=row
    name,version=filename.split("-")[:2]
    dest=target/filename
    def file_sha(path):
        h=hashlib.sha256()
        with open(path,"rb") as f:
            for block in iter(lambda:f.read(4<<20),b""):h.update(block)
        return h.hexdigest()
    if dest.exists() and file_sha(dest)==expected:return
    args=["curl","-fsSL","--retry","3","--connect-timeout","10"]
    release=json.loads(subprocess.check_output(args+[f"https://pypi.org/pypi/{name}/{version}/json"]))
    match,=[f for f in release["urls"] if f["filename"]==filename and f["digests"]["sha256"]==expected]
    with tempfile.NamedTemporaryFile(dir=target) as f:
        subprocess.run(args+["-o",f.name,match["url"]],check=True)
        if file_sha(f.name)!=expected:raise ValueError(filename)
        with open(f.name,"rb") as src:
            import shutil
            shutil.copyfile(src.name,dest)


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("directory",type=Path)
    target=ap.parse_args().directory
    target.mkdir(parents=True,exist_ok=True)
    lock=json.loads((ROOT/"acceptance/runs/v01-four-9455/wheel-lock.json").read_text())
    upstream=[(name,sha,target) for name,sha in lock.items() if name.split("-")[0] not in
              {"ride_queue_activation_example","ride_control_plane","thunderagent","vllm_hust_thunderagent_controller"}]
    list(ThreadPoolExecutor(4).map(fetch,upstream))
