"""Retrieve only allowlisted evidence from the named workspace run."""
import base64, hashlib, json, shlex, sys, time, zlib
from pathlib import Path
from jobs import api, folder
run=sys.argv[1]
assert run.replace("-","").isalnum()
root="/data/shared_upload/myc-ride-v01-4010838d/"+run
allow=["effects.jsonl","cancel.json","kv-api.json","chat.json","replicas.json","sample.json","distribution.json","trace.jsonl","model-config.json","models.json","migration-identity.json","programs-state.json","model-before.prom","model-after.prom","controller-before.prom","controller-after.prom"]
allow += ["model-samples.jsonl","controller-samples.jsonl"]
allow += [arm+"/"+name for arm in ("model","controller") for name in ("requests.jsonl","programs.jsonl","run.json")]
if run.startswith("paired-"):
    for arm in ("native", "ray-default", "model", "controller"):
        allow.extend(f"{arm}/{name}" for name in ("catalog.json", "failure.json", "argv.json"))
        for count in (4, 12):
            allow.extend(f"{arm}/{count}/{name}" for name in ("requests.jsonl", "programs.jsonl", "run.json"))
            allow.extend(f"{arm}/{count}-{name}" for name in ("metrics.jsonl", "client.log"))
if run.startswith("mb0-"):
    for arm in ("native","ray-default","model"):
        allow.extend(f"{arm}/{p}" for p in ("failure.json","catalog.json","argv.json","identity.json","configuration.json"))
        for variant in ("capacity","low-stream","low-full","high-stream","high-full"):
            allow.extend(f"{arm}/{variant}/{p}" for p in ("requests.jsonl","run.json"))
script="""import base64,zlib,hashlib,json
from pathlib import Path
root=Path(ROOT)
for name in FILES:
    p=root/name
    if p.is_file():
        data=p.read_bytes()
        print("EVIDENCE",name,hashlib.sha256(data).hexdigest(),base64.b64encode(zlib.compress(data)).decode())
""".replace("ROOT",repr(root)).replace("FILES",repr(allow))
name="ride-v01-collect-"+run+"-"+str(int(time.time()))
assert api("/api/version")["session_name"]=="session_2026-12-03_17-51-15_681860_1"
api("/api/jobs/",{"submission_id":name,"entrypoint":shlex.join(["python3","-c",script]),"entrypoint_num_cpus":0})
for _ in range(50):
    row=api("/api/jobs/"+name)
    if row["status"] in ("FAILED","STOPPED","SUCCEEDED"):break
    time.sleep(1)
assert row["status"]=="SUCCEEDED"
for l in api("/api/jobs/"+name+"/logs")["logs"].splitlines():
    if l.startswith("EVIDENCE "):
        _,path,sha,encoded=l.split()
        assert path in allow
        buf=zlib.decompress(base64.b64decode(encoded))
        assert hashlib.sha256(buf).hexdigest()==sha
        dest=folder/run/path
        dest.parent.mkdir(parents=True,exist_ok=True)
        dest.write_bytes(buf)
        print(path,len(buf),sha)
