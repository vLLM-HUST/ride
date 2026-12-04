"""Join the original MB0 client clock to the same request, app and replica access records."""
import json,re
from pathlib import Path
root=Path(__file__).resolve().parent
prior=root.parent/"runs/v01-four-9455"
matched=[]
for host in ("tm1","tm2","tm4"):
    source=prior/f"ride-v01-mb0-formal-{host}.log"
    lines=source.read_text().splitlines()
    for arm in ("native","ray-default","model"):
        for p in sorted((prior/f"mb0-formal-{host}"/arm).glob("*/requests.jsonl")):
            for row in map(json.loads,p.read_text().splitlines()):
                latency=row["end"]-row["dispatch"]
                if latency<30:continue
                rid=row["id"]; app="ride-v01-mb0-model"
                if arm=="model":app+=r"-[a-f0-9]+"
                pairs={}
                for role,ending in [("OpenAiIngress",r"POST .*? 200"),("LLMServer:qwen","CALL chat OK")]:
                    pattern=rf"{app}_{role} \S+ {re.escape(rid)} -- {ending} ([\d.]+)ms"
                    samples=[(i+1,float(m[1])/1000) for i,line in enumerate(lines) if (m:=re.search(pattern,line))]
                    if samples:pairs[role]=samples
                matched.append(dict(host=host,arm=arm,variant=p.parent.name,id=rid,client_s=latency,log=source.name,access=pairs))
print(json.dumps(matched,indent=2))
