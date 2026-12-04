"""Copy checksum-locked RIDE 7B weights to this workspace's dedicated RWX NVMe volume."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys

source = Path("/data/shared_upload/myc-ride-prod-260-assets/Qwen2.5-7B-Instruct")
dest = Path("/workspace/home/ride-production-260/models/Qwen2.5-7B-Instruct")
locks = dict(line.rstrip().split() for line in sys.stdin if line.strip())
if len(locks) != 11 or set(locks) != {p.name for p in source.iterdir()}:
    raise RuntimeError("Unexpected source manifest")
def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream,"sha256").hexdigest()
dest.mkdir(mode=0o700,parents=True,exist_ok=True)
for name, expected in locks.items():
    target = dest/name
    if not target.exists():
        if shutil.disk_usage(dest).free < (source/name).stat().st_size + (2 << 30):
            raise RuntimeError("Insufficient workspace PVC capacity")
        part = dest/(name+".pending")
        with (source/name).open("rb") as inp, part.open("wb") as out:
            shutil.copyfileobj(inp,out,8 << 20)
            out.flush()
            os.fsync(out.fileno())
        if digest(part) != expected:
            raise RuntimeError("Copied bytes differ: "+name)
        part.rename(target)
    if digest(target) != expected:
        raise RuntimeError("Durable readback differs: "+name)
    print(json.dumps(dict(name=name,size=target.stat().st_size,sha256=expected)),flush=True)
print("verified",len(locks),flush=True)
