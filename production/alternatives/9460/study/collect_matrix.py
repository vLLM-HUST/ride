"""Export and independently verify an entire sealed study without writing any files in the workspace."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tarfile
from tempfile import NamedTemporaryFile
from read_transport import retry, stream_to
from operate import DEPLOY,HERE,K,call,install


def main():
    if len(sys.argv)<3:raise SystemExit("collect_matrix.py DESTINATION --expected-run ... --expected-binding ... --manifest-sha256 ...")
    target=Path(sys.argv[1])
    if target.exists():raise FileExistsError(target)
    head,capsule=retry(lambda:install({"archive.py":HERE/"archive.py"}))
    with NamedTemporaryFile(dir=target.parent) as temp:
        stream_to(call,[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/archive.py",*sys.argv[2:]],temp)
        temp.flush();os.fsync(temp.fileno())
        seen={}
        manifest=None
        with tarfile.open(temp.name,mode="r|gz") as data:
            for entry in data:
                if manifest is not None:raise ValueError("files after evidence manifest")
                if not entry.isfile() or Path(entry.name).is_absolute() or ".." in Path(entry.name).parts or entry.name in seen:
                    raise ValueError("non-regular or repeated result")
                stream=data.extractfile(entry)
                if entry.name=="evidence-manifest.json":
                    manifest=json.load(stream)
                    if seen!=manifest["files"]:raise ValueError("local evidence manifest mismatch")
                else:
                    digest=hashlib.sha256()
                    for chunk in iter(lambda:stream.read(1024*1024),b""):digest.update(chunk)
                    seen[entry.name]={"sha256":digest.hexdigest(),"bytes":entry.size}
        if not manifest or seen!=manifest["files"] or seen["frozen.json"]["sha256"]!=manifest["seal"] or seen["binding.json"]["sha256"]!=manifest["binding"]:
            raise ValueError("invalid archive seals")
        os.link(temp.name,target)
    print(json.dumps(dict(files=len(seen),bytes=target.stat().st_size,seal=manifest["seal"],phase=manifest["phase"])))


if __name__=="__main__":main()
