"""Freeze and verify the actual model, tokenizer and configuration bytes on a workspace."""
import argparse
import hashlib
import json
import os
import stat
from pathlib import Path


def inventory(root):
    root=Path(root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Expected a model directory")
    records={}
    for directory,subdirs,files in os.walk(root,followlinks=False):
        subdirs[:]=sorted(s for s in subdirs if s not in (".cache",".git"))
        base=Path(directory)
        if any((base/s).is_symlink() for s in subdirs):
            raise ValueError("Cannot certify symlinked model subdirectories")
        for name in sorted(files):
            path=base/name
            before=path.stat()
            if not stat.S_ISREG(before.st_mode):raise ValueError("Expected regular model file")
            sha=hashlib.sha256()
            with path.open("rb") as f:
                for chunk in iter(lambda:f.read(4<<20),b""):sha.update(chunk)
            after=path.stat()
            if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)!=(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns):
                raise RuntimeError("Model changed while hashing")
            records[str(path.relative_to(root))]={"size":after.st_size,"sha256":sha.hexdigest()}
    if "config.json" not in records or not any(k.endswith((".safetensors",".bin",".gguf")) for k in records):
        raise ValueError("Model configuration and weights are required")
    if not any(Path(k).name.startswith(("tokenizer","vocab.","spiece.")) for k in records):
        raise ValueError("Tokenizer artifacts are required")
    canonical=json.dumps(records,sort_keys=True,separators=(",",":")).encode()
    return {"schema":"ride.model-tree/v1","sha256":hashlib.sha256(canonical).hexdigest(),"files":records}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=("freeze","verify"));p.add_argument("directory",type=Path);p.add_argument("lock",type=Path)
    a=p.parse_args()
    result=inventory(a.directory)
    if a.mode=="freeze":
        with a.lock.open("x") as f:json.dump(result,f,indent=2);f.write("\n")
    elif result!=json.loads(a.lock.read_text()):
        raise ValueError("Model bytes differ from frozen inventory")
    print(result["sha256"])


if __name__=="__main__":
    main()
