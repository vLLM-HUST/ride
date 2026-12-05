"""Verify and atomically save both native stock controls without extracting untrusted paths."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import tarfile
import tempfile
from read_transport import retry, stream_to
from operate import DEPLOY,HERE,K,call,install
from stock_archive import eligible


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target",type=Path)
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--expected-runtime",required=True)
    parser.add_argument("--wait-for",type=Path,help="original successful stock submit receipt")
    args=parser.parse_args()
    target=args.target
    if target.exists():raise FileExistsError(target)
    head,cap=retry(lambda:install({"stock_archive.py":HERE/"stock_archive.py"}))
    remote=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python"]
    identity=["--expected-run",args.expected_run,"--expected-runtime",args.expected_runtime]
    if args.wait_for:
        receipt=json.loads(args.wait_for.read_bytes())
        capsule=receipt["source"]
        if not re.fullmatch("[0-9a-f]{64}",capsule):raise ValueError("invalid stock runtime capsule")
        script=DEPLOY+"/p6-capsules/"+capsule+"/shadow.py"
        previous=None
        with target.with_suffix(".observation.jsonl").open("a",buffering=1) as f:
            while True:
                try:
                    raw=call([*remote,script,"status",*identity],capture_output=True).stdout
                    row=json.loads(raw)
                except (OSError,subprocess.CalledProcessError,json.JSONDecodeError) as exc:
                    row={"error":type(exc).__name__}
                else:
                    if row["job"]!=receipt["job"] or row["source"]!=capsule:
                        raise ValueError("live stock records refer to a different Job")
                if row!=previous:
                    f.write(json.dumps(dict(observed=time.time(),**row))+"\n")
                    previous=row
                if row.get("status")=="SUCCEEDED":break
                if row.get("status") in ("STOPPED","FAILED"):
                    raise RuntimeError("stock campaign terminated before successful collection")
                time.sleep(60)
    with tempfile.NamedTemporaryFile(dir=target.parent) as tmp:
        stream_to(call,[*remote,cap+"/stock_archive.py",*identity],tmp)
        tmp.flush();os.fsync(tmp.fileno())
        files={};manifest=None
        with tarfile.open(tmp.name,"r|gz") as archive:
            for entry in archive:
                if manifest is not None or not entry.isfile() or entry.name in files:raise ValueError("invalid evidence archive")
                stream=archive.extractfile(entry)
                if entry.name=="manifest.json":
                    manifest=json.load(stream);continue
                if not eligible(entry.name):raise ValueError("unexpected stock evidence")
                digest=hashlib.sha256();size=0
                for piece in iter(lambda:stream.read(1024*1024),b""):
                    digest.update(piece);size+=len(piece)
                files[entry.name]=dict(bytes=size,sha256=digest.hexdigest())
        if not manifest or manifest["compared"]!=162 or files!=manifest["files"]:raise ValueError("invalid stock result manifest")
        os.link(tmp.name,target)
    print(json.dumps(dict(path=str(target),bytes=target.stat().st_size,compared=162,files=len(files),original_seal=manifest["original_seal"])))


if __name__=="__main__":main()
