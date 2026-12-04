"""Replay the byte-identified submitted E0 or workload with a fresh experiment ID."""
import gzip,hashlib,json,re,sys
from pathlib import Path
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent/"runs/v01-four-9455"))
from workspace_lifecycle import SESSION,api,submit
kind,fresh=sys.argv[1:]
if kind not in ("e0scale02","mb3bench01") or fresh==kind or not re.fullmatch(kind[:-2]+"[a-z0-9]+",fresh):
    raise ValueError("Choose E0 or benchmark, and supply a new scoped run ID")
if api("/api/version")["session_name"]!=SESSION:
    raise ValueError("Workspace session identity differs")
code=gzip.decompress((d/kind/"submitted.py.gz").read_bytes())
record=json.loads((d/"source-identity.json").read_text())["jobs"][kind]
if hashlib.sha256(code).hexdigest()!=record["source_sha256"]:
    raise ValueError("Stored driver differs from the submitted Ray Job")
source,count=re.subn("^run_id="+repr(kind)+"$", "run_id="+repr(fresh), code.decode(), flags=re.M)
if count!=1:
    raise ValueError("Expected exactly one scoped experiment identifier")
print(submit("ride-v01-"+fresh,source))
