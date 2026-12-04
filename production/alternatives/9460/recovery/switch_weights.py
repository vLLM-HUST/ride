"""On the NFS server, replace only our 7B model directory after independent PVC readback."""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import sys

root = Path("/var/lib/npc-tohk/nfs/upload/myc-ride-prod-260-assets")
name = "Qwen2.5-7B-Instruct"
source = root/name
backup = root/(name+".verified-source")
pvc = Path("/workspace/home/ride-production-260/models")/name
locks = dict(line.split() for line in sys.stdin if line.strip())
if len(locks) != 11 or not root.is_dir() or root.is_symlink():
    raise ValueError("Unrecognized transfer")
def original(directory):
    if directory.is_symlink() or {item.name for item in directory.iterdir()} != set(locks):
        raise ValueError("Original directory changed")
    for entry in directory.iterdir():
        if entry.is_symlink() or not entry.is_file() or entry.stat().st_nlink != 1:
            raise ValueError("Unexpected model source object")
if sys.argv[1] == "switch":
    original(source)
    backup.symlink_to(pvc)
    exchange = ctypes.CDLL(None, use_errno=True).renameat2
    if exchange(-100,os.fsencode(source),-100,os.fsencode(backup),2):
        error = ctypes.get_errno()
        backup.unlink()
        raise OSError(error,os.strerror(error))
elif sys.argv[1] == "reclaim":
    if source.readlink()!=pvc:
        raise ValueError("Unrecognized active model link")
    original(backup)
    for entry in backup.iterdir():
        digest = hashlib.sha256()
        with entry.open('rb') as f:
            for chunk in iter(lambda:f.read(8<<20),b''):digest.update(chunk)
        if digest.hexdigest()!=locks[entry.name]:raise ValueError("Source differs from approved checksum")
    size=sum(f.stat().st_size for f in backup.iterdir())
    for f in backup.iterdir(): f.unlink()
    backup.rmdir()
    print(json.dumps(dict(bytes_reclaimed=size,files=len(locks))))
else:
    raise ValueError("Expected switch or reclaim")
print(source,os.readlink(source))
