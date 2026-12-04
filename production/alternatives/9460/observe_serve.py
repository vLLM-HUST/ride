"""Read Ray Serve controller state in the authorized 9460 workspace head."""
import json
from datetime import datetime,timezone
from pathlib import Path
import urllib.request
root=Path("/workspace/home/ride-production-260")
active=json.loads((root/"active.json").read_text())
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
req=urllib.request.Request(active['dashboard']+'/api/serve/applications/',headers={'Authorization':'Bearer '+(root/'management/ray.token').read_text().strip()})
with opener.open(req,timeout=10) as r: apps=json.load(r)['applications']
result={}
for k,v in apps.items():
    if k.startswith('myc-ride-9460'):
        result[k]=dict(status=v['status'],route=v['route_prefix'],deployments={
          dep:dict(status=x['status'],replicas=[{a:y.get(a) for a in ('state','replica_id','node_id','node_ip','pid','actor_id')} for y in x['replicas']])
          for dep,x in v['deployments'].items()})
print(json.dumps(dict(time=datetime.now(timezone.utc).isoformat(),run=active['run'],applications=result)))
