"""Verify and atomically save both native stock controls without extracting untrusted paths."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tarfile
import tempfile
from operate import DEPLOY,HERE,K,call,install
from stock_archive import eligible


def main():
    if len(sys.argv)<3:raise SystemExit("collect_stock.py DESTINATION --expected-run ... --expected-runtime ...")
    target=Path(sys.argv[1])
    if target.exists():raise FileExistsError(target)
    head,cap=install({"stock_archive.py":HERE/"stock_archive.py"})
    with tempfile.NamedTemporaryFile(dir=target.parent) as tmp:
        call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",cap+"/stock_archive.py",*sys.argv[2:]],stdout=tmp)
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
