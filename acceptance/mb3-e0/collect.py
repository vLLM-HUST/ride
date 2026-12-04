"""Read only named accepted evidence files below this trial's directory."""
from pathlib import Path
import base64,hashlib,json,re,shlex,sys,time,zlib
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent/"runs/v01-four-9455"))
from workspace_lifecycle import api,SESSION,ROOT
run=sys.argv[1]
assert re.fullmatch("[a-z0-9]+",run) and api("/api/version")["session_name"]==SESSION
files=sys.argv[2:] or ["effects.jsonl"]
for f in files:
    assert re.fullmatch("[a-zA-Z0-9_.-]+",f)
script=f"""import hashlib,zlib,base64
from pathlib import Path
for name in {files!r}:
 data=(Path({ROOT!r})/{run!r}/name).read_bytes()
 print("BYTES",name,hashlib.sha256(data).hexdigest(),base64.b64encode(zlib.compress(data)).decode())
"""
name="ride-v01-read-"+run+"-"+str(time.time_ns())
api("/api/jobs/",dict(submission_id=name,entrypoint=shlex.join(["python3","-c",script]),entrypoint_num_cpus=0))
while (s:=api("/api/jobs/"+name)["status"]) in ("PENDING","RUNNING"):time.sleep(1)
assert s=="SUCCEEDED",s
seen=set()
for line in api("/api/jobs/"+name+"/logs")["logs"].splitlines():
    if line.startswith("BYTES "):
        _,n,digest,enc=line.split()
        assert n in files
        raw=zlib.decompress(base64.b64decode(enc))
        assert hashlib.sha256(raw).hexdigest()==digest
        (d/run).mkdir(exist_ok=True)
        (d/run/n).write_bytes(raw)
        seen.add(n)
assert seen==set(files)
