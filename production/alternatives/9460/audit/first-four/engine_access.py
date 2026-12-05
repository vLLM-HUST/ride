"""Read completed model calls inside the measured request window; keep random IDs unmapped."""
from datetime import datetime,timezone
import hashlib,json,re
from pathlib import Path
root=Path("/tmp/r9460-ac4617c8/ray/session_latest/logs/serve")
file=root/"replica_ride-v01-9460-p6-7c010000_LLMServer_qwen-0_5b_gj5kczrf.log"
rows=[]
for n,line in enumerate(file.open("rb"),1):
    m=re.match(rb"INFO ([\d-]+ [\d:,]+) ride-v01-9460-p6-7c010000_LLMServer:qwen-0_5b gj5kczrf (\S+) -- CALL chat OK ([\d.]+)ms",line)
    if not m:continue
    dt=datetime.strptime(m[1].decode(),"%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc).timestamp()
    if 1796420391.4040434<=dt<=1796420557.0227365:
        rows.append(dict(line=n,request=m[2].decode(),end=dt,milliseconds=float(m[3]),sha256=hashlib.sha256(line).hexdigest()))
print(json.dumps(dict(file=file.name,timezone="UTC (container)",rows=rows),indent=2))
