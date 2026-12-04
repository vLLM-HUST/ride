"""Compare credential fingerprints to all 64-hex values in the local export; print no secrets."""
import argparse
import hashlib
import re
import sys
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument("directory",type=Path)
args=p.parse_args()
fingerprints=set(sys.stdin.read().split())
if not fingerprints or any(not re.fullmatch("[a-f0-9]{64}",v) for v in fingerprints):
    raise ValueError("only SHA256 fingerprints, one per token, on stdin")
matches=[]
files=0
for path in args.directory.rglob("*"):
    if not path.is_file() or path.is_symlink() or "__pycache__" in path.parts:continue
    files+=1
    raw=path.read_bytes()
    for match in re.finditer(rb"[a-fA-F0-9]{64}",raw):
        if hashlib.sha256(match.group()).hexdigest() in fingerprints:
            matches.append(str(path))
            break
print({"files":files,"credentials_checked":len(fingerprints),"matches":matches})
if matches:raise SystemExit(3)
