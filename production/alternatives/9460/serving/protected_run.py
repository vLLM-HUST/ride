"""Keep the private Ray credential out of exported diagnostics, including library stderr."""
import os
from pathlib import Path
import subprocess
import sys

base=Path(__file__).resolve().parent
name,*args=sys.argv[1:]
if name not in ("direct_probe.py","fastapi_ab.py","real_ingress_ab.py","verify.py","job.py","read_app.py"):
    raise ValueError("unknown qualification entrypoint")
secret=(base.parent/"management/ray.token").read_bytes().strip()
if len(secret)<32:raise ValueError("invalid scoped credential")
proc=subprocess.Popen([sys.executable,"-u",str(base/name),*args],stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
for row in proc.stdout:
    sys.stdout.buffer.write(row.replace(secret,b"[REDACTED]"))
    sys.stdout.buffer.flush()
raise SystemExit(proc.wait())
