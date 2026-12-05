"""Read only exact replica process stderr/out; record allowlisted cache fields and raw line digests."""
import hashlib,json,re,sys
from pathlib import Path
pid=int(sys.argv[1]); root=Path("/tmp/r9460-ac4617c8/ray/session_latest/logs")
files=sorted(root.glob(f"worker-*-*-{pid}.*"))
result={}
for path in files:
    if not re.fullmatch(r"worker-[a-f0-9]+-[a-f0-9]+-"+str(pid)+r"\.(?:err|out)",path.name):continue
    ev=[]; total=0
    for number,raw in enumerate(path.open("rb"),1):
        total=number
        line=re.sub(rb"\x1b\[[0-9;]*m",b"",raw)
        item={}
        if b"Initializing a V1 LLM engine" in line:
            for field in (b"enable_prefix_caching",b"enforce_eager"):
                m=re.search(field+rb"=(True|False)",line)
                if m:item[field.decode()]=m[1].decode()
        m=re.search(rb"Prefix cache hit rate:\s*([\d.]+)%",line,re.I)
        if m:
            item["rolling_hit_percent"]=float(m[1])
            dt=re.search(rb"\d\d-\d\d \d\d:\d\d:\d\d",line)
            if dt:item["log_timestamp"]=dt[0].decode()
        if item:ev.append(dict(line=number,sha256=hashlib.sha256(raw).hexdigest(),**item))
    result[path.name]={"lines":total,"items":ev}
print(json.dumps(result,indent=2))
