"""Stage local release files via scoped, idempotent Ray Jobs and verify content."""
import base64, hashlib, json, shlex, sys, time, zlib
from pathlib import Path
from jobs import api
root="/data/shared_upload/myc-ride-v01-4010838d"
assert api("/api/version")["session_name"]=="session_2026-12-03_17-51-15_681860_1"
for filename in sys.argv[1:]:
    path=Path(filename)
    data=path.read_bytes()
    digest=hashlib.sha256(data).hexdigest()
    for index,start in enumerate(range(0,len(data),40000)):
        chunk=data[start:start+40000]
        script=f"from pathlib import Path; import base64; Path({root!r},'{digest}.{index}').write_bytes(base64.b64decode({base64.b64encode(chunk).decode()!r}))"
        if start+len(chunk)==len(data):
            script+=f"\nimport hashlib; data=b''.join(Path({root!r},'{digest}.'+str(i)).read_bytes() for i in range({index+1})); assert hashlib.sha256(data).hexdigest()=={digest!r}; Path({root!r},{path.name!r}).write_bytes(data)"
        name=f"ride-v01-file-{digest[:16]}-{index}"
        try: row=api("/api/jobs/"+name)
        except Exception: row=api("/api/jobs/",{"submission_id":name,"entrypoint":shlex.join(["python3","-c",script]),"entrypoint_num_cpus":0})
        while row.get("status") not in ("FAILED","STOPPED","SUCCEEDED"):
            time.sleep(1)
            row=api("/api/jobs/"+name)
        print(name,row["status"],path.name,flush=True)
        assert row["status"]=="SUCCEEDED"
