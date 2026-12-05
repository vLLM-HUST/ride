"""Read a named frozen group; never emit spec environments, credentials or full logs."""
import hashlib
import json
import re
import sys
from pathlib import Path
from urllib.request import Request,urlopen

base=Path("/workspace/home/ride-production-260")
variant="51efa423c1f74ca0646f80f671386268d39daa72eaf92b80e47a19a4c2c2d347"
run="ride-9460-private-aaf2ac4617c8"
active=json.loads((base/"active.json").read_bytes())
assert active["run"]==run
root=base/"p6-candidates"/variant/"p6-study"/run/"study"
frozen=(root/"frozen.json").read_bytes()
result={"frozen_sha256":hashlib.sha256(frozen).hexdigest(),"windows":{}}
for item in json.loads(frozen)["jobs"][:4]:
    key=item["key"];setup=root/("setup-"+key);pk=root/key;row={}
    for name,path in [("runtime",pk/"runtime.json"),("arm",setup/"arm.json"),("activate",setup/"activate.json")]:
        if path.is_file():row[name]=json.loads(path.read_bytes())
    ledger=setup/"owned.jsonl"
    if ledger.is_file():
        row["owned"]=[{k:d.get(k) for k in ("id","job_id")} for d in map(json.loads,ledger.read_text().splitlines())]
    if item["arm"]=="ride-request":
        health=json.loads((setup/"request-health.json").read_bytes())
        row["health"]={k:v for k,v in health.items() if k in ("backend","identity","member")}
        sub=row["runtime"]["mods"][0]["job_id"]
        assert re.fullmatch(r"ride-controller-[a-zA-Z0-9_-]+",sub)
        token=(base/"management/ray.token").read_text().strip()
        req=Request(active["dashboard"]+"/api/jobs/"+sub+"/logs",headers={"Authorization":"Bearer "+token})
        with urlopen(req,timeout=6) as response:
            log=json.load(response)["logs"]
        matches=[l for l in log.splitlines() if re.search(r'"POST /v1/chat/completions HTTP/1\.[01]" 200',l)]
        cname=r"prod-r0-n1-m0-ride-request-93101-[0-9]+"
        uuid=r"(?<![0-9a-f])(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})(?![0-9a-f])"
        row["log_id_evidence"]={"client_ids":sorted(set(re.findall(cname,log))),"uuids":sorted(set(re.findall(uuid,log))),
            "same_line_pairs":[(re.findall(cname,l),re.findall(uuid,l)) for l in log.splitlines() if re.search(cname,l) and re.search(uuid,l)]}
        row["http_access_200_count"]=len(matches)
        row["logs_size_bytes"]=len(log.encode())
        row["successful_post_lines_sha256"]=hashlib.sha256("\n".join(matches).encode()).hexdigest()
    result["windows"][key]=row
print(json.dumps(result,indent=2))
