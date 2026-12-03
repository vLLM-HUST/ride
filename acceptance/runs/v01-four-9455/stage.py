"""Materialize the pinned runtime on the dedicated workspace volume only."""
import hashlib, json, os, platform, urllib.request, sys, zipfile
from pathlib import Path
root=Path("/data/shared_upload/myc-ride-v01-4010838d")
root.mkdir(exist_ok=True)
print("PYTHON",sys.version,"MACHINE",platform.machine(),flush=True)
def sha(data): return hashlib.sha256(data).hexdigest()
def stage(wheels,patch):
    for name,digest in wheels.items():
        package,version=name.split("-")[:2]
        record=json.load(urllib.request.urlopen("https://pypi.org/pypi/"+package+"/"+version+"/json",timeout=20))
        url=next(x["url"] for x in record["urls"] if x["filename"]==name and x["digests"]["sha256"]==digest)
        target=root/name
        if not target.exists():
            data=urllib.request.urlopen(url,timeout=90).read()
            assert sha(data)==digest
            target.write_bytes(data)
        assert sha(target.read_bytes())==digest
        print("STAGED",name,digest,flush=True)
    import base64,zlib
    data=zlib.decompress(base64.b64decode(patch))
    assert sha(data)=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
    (root/"ingress.py").write_bytes(data)
