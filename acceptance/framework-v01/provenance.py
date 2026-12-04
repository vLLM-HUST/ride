"""Export the exact source Ray Jobs executed; verify the operator's submission hash."""
import ast
import base64
import gzip
import hashlib
import re
import shlex
import sys
import zlib
from pathlib import Path

from access import api

for name in sys.argv[1:]:
    assert re.fullmatch(r"framework[a-z0-9]+|mb0-framework-tm[124]", name)
    folder = Path(__file__).resolve().parent / name
    job = api("/api/jobs/ride-v01-" + name)
    cmd = shlex.split(job["entrypoint"])[-1]
    blob = re.search(r"b64decode\(('.*?')\)", cmd)
    source = zlib.decompress(base64.b64decode(ast.literal_eval(blob[1])))
    digest = hashlib.sha256(source).hexdigest()
    folder.mkdir(exist_ok=True)
    record = folder / "submitted.sha256"
    if record.exists() and record.read_text().strip() != digest:
        raise ValueError("Submitted source digest mismatch")
    (folder / "executed.py.gz").write_bytes(gzip.compress(source, mtime=0))
    (folder / "executed.sha256").write_text(digest + "\n")
    print(name, digest)
