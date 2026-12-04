"""Dispatch a frozen tool to the authenticated head, retaining credentials inside its workspace."""
import argparse
import hashlib
import json
import re
import time
from pathlib import Path

from check_bridge import TOOLS
from release import access, canonical, check_platform, code_for, fetch_job, owned_job, state_dir


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("state",type=Path)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--tool",choices=sorted(TOOLS),required=True)
    p.add_argument("--operation",required=True)
    args,tail=p.parse_known_args()
    if tail and tail[0]!="--":p.error("Place all qualification tool arguments after --")
    if not re.fullmatch("[a-z0-9][a-z0-9-]{0,48}",args.operation):p.error("Invalid operation ID")
    with state_dir(args.state) as state:
        cur=state.row["current"]
        if not cur or cur["run"]!=args.expected_run or state.row["pending"]:raise ValueError("Live generation differs")
        release=state.release(cur)
        profile=release["profile"]
        check_platform(profile)
        if owned_job("ride-"+cur["run"],code_for(cur["run"],release))["status"]!="RUNNING":
            raise RuntimeError("Expected service generation is not running")
        if TOOLS[args.tool] not in profile["check_files"]:raise ValueError("Tool not included in this release capsule")
        folder=Path(profile["shared"])/"production"/cur["run"]/"checks"
        data=canonical(dict(tool=args.tool,argv=tail[1:]))
        code=f"""import json,os,time
from pathlib import Path
folder=Path({str(folder)!r})
req=folder/{(args.operation+".request")!r}
raw={data!r}
tmp=req.with_name(req.name+'.'+str(os.getpid())+'.tmp')
try:
    with tmp.open('xb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
    try:os.link(tmp,req)
    except FileExistsError:pass
finally:tmp.unlink(missing_ok=True)
if req.read_bytes()!=raw:raise ValueError('Conflicting operation payload')
out=folder/{(args.operation+".json")!r}
deadline=time.monotonic()+10800
while not out.exists() and time.monotonic()<deadline:
    if (folder.parent/'finished').exists():raise RuntimeError('Service stopped')
    time.sleep(2)
print('RIDE_QUALIFICATION '+out.read_text().strip())
"""
        name="ride-dispatch-"+cur["run"]+"-"+args.operation+"-"+hashlib.sha256(data).hexdigest()[:8]
        owned_job(name,code,submit_if_absent=True)
    while (j:=fetch_job(name)) and j["status"] in ("PENDING","RUNNING"):time.sleep(5)
    if not j or j["status"]!="SUCCEEDED":raise RuntimeError("Dispatch did not complete: "+name)
    logs=access.api("/api/jobs/"+name+"/logs")["logs"]
    row,=[json.loads(l.removeprefix("RIDE_QUALIFICATION ")) for l in logs.splitlines() if l.startswith("RIDE_QUALIFICATION ")]
    print(json.dumps(row))
    if row["status"]!="SUCCEEDED":raise SystemExit(3)


if __name__=="__main__":main()
