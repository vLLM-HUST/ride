import json,sys
from pathlib import Path
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent/"runs/v01-four-9455"))
from access import api
name="ride-v01-"+sys.argv[1]
row=api("/api/jobs/"+name)
log=api("/api/jobs/"+name+"/logs")["logs"]
# Ray echoes the entire compressed driver. Keep operator output, omit encoded duplicate.
log="\n".join(l for l in log.splitlines() if "base64.b64decode(" not in l)
out=d/sys.argv[1];out.mkdir(exist_ok=True)
(out/"ray.log").write_text(log)
(out/"job.json").write_text(json.dumps({k:row[k] for k in ("submission_id","status","start_time","end_time")},indent=2))
print(row["status"])
print("\n".join(l[:480] for l in log.splitlines() if any(x in l for x in [" E0 ","Error:","Exception:","Traceback"]))[-2600:])
