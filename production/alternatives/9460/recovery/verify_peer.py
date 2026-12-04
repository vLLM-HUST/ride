"""Read every byte from the workspace PVC on an independently selected worker."""
import hashlib
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
for name, expected in (line.split() for line in sys.stdin if line.strip()):
    with (root/name).open("rb") as f:
        actual=hashlib.file_digest(f,"sha256").hexdigest()
    if actual!=expected: raise ValueError(name+" mismatch")
    print(json.dumps(dict(name=name,sha256=actual)),flush=True)
