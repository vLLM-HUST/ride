"""Export diagnosed Python exception types and messages without environment or stack dumps."""
import json
import re
import sys
import urllib.request
from pathlib import Path

job,generation=sys.argv[1:]
base=Path("/workspace/home/ride-production-260")
active=json.loads((base/"active.json").read_bytes())
if active["run"]!=generation or not re.fullmatch(r'ride-(model|controller|mixed)-[A-Za-z0-9_-]+',job):
    raise ValueError("Expected an isolated Job")
key=Path(active["token_file"]).read_text().strip()
request=urllib.request.Request(active["dashboard"]+"/api/jobs/"+job+"/logs",headers={"Authorization":"Bearer "+key})
with urllib.request.urlopen(request,timeout=8) as response:logs=json.load(response)["logs"]
for path in (base/"control-state"/generation).rglob("*.token"):
    if path.is_file():logs=logs.replace(path.read_text().strip(),"[redacted]")
logs=logs.replace(key,"[redacted]")
messages={}
for raw in logs.splitlines():
    line=re.sub(r'\x1b\[[0-9;]*m','',raw)
    match=re.search(r'\b([A-Za-z]+(?:Error|Exception)):\s+(.+)',line)
    if not match:continue
    kind,detail=match.groups()
    if re.search(r'environ|secret|password|TOKEN|Authorization|credential',detail,re.I):continue
    msg=kind+": "+re.sub(r'\b[A-Za-z0-9_+/-]{32,}\b','[id redacted]',detail[:240])
    messages[msg]=messages.get(msg,0)+1
print(json.dumps(messages,indent=2))
