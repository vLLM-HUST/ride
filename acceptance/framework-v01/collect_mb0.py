"""Read the frozen ordinary-chat records through an idempotent, read-only Ray Job."""
import base64,hashlib,json,re,sys,time,zlib
from pathlib import Path
from access import ROOT,SESSION,api,submit

run=sys.argv[1]
assert re.fullmatch("mb0-framework-tm[124]",run) and api("/api/version")["session_name"]==SESSION
folder=Path(__file__).resolve().parent/run
files=[arm+"/"+variant+"/"+file for arm in ("native","ray-default","model")
       for variant in ("low-stream","low-full","high-stream","high-full") for file in ("run.json","requests.jsonl")]
files+=["native/argv.json","model/identity.json","model/configuration.json"]
code=f"""import hashlib,zlib,base64,json
from pathlib import Path
root=Path({ROOT!r})/{run!r}
for relative in {files!r}:
    raw=(root/relative).read_bytes()
    print('MB0_RECORD',relative,hashlib.sha256(raw).hexdigest(),base64.b64encode(zlib.compress(raw)).decode())
"""
name="ride-v01-read-final-"+run
# Only terminal runs have immutable request files. Reuse the same readback after a lost SSH response.
if api("/api/jobs/ride-v01-"+run)["status"]!="SUCCEEDED":raise ValueError("Experiment has not finished")
try:
    status=api("/api/jobs/"+name)["status"]
except RuntimeError as e:
    if "404" not in str(e):raise
    submit(name,code)
while (status:=api("/api/jobs/"+name)["status"]) in ("PENDING","RUNNING"):time.sleep(2)
if status!="SUCCEEDED":raise RuntimeError(status)
seen=set()
for line in api("/api/jobs/"+name+"/logs")["logs"].splitlines():
    if not line.startswith("MB0_RECORD "):continue
    _,relative,digest,encoded=line.split()
    raw=zlib.decompress(base64.b64decode(encoded))
    if relative not in files or hashlib.sha256(raw).hexdigest()!=digest:raise ValueError("Unexpected evidence")
    path=folder/relative;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
    seen.add(relative)
if seen!=set(files):raise ValueError(f"Missing records: {set(files)-seen}")
print(name,len(seen),"verified files")
