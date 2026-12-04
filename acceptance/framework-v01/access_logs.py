"""Recover replica-level access logs before Ray's driver's log deduplicator."""
import json
import re
import sys
import time
from pathlib import Path

from access import api, submit, SESSION

folder = Path(__file__).resolve().parent / sys.argv[1]
events = list(map(json.loads, (folder / "events.jsonl").read_text().splitlines()))
identity, = [r for r in events if r["event"] == "identity"]
app = identity["application"]
assert re.fullmatch(r"ride-v01-framework[a-z0-9]+-[a-f0-9]+",app)
assert api("/api/version")["session_name"] == SESSION
replicas, = [r["readback"]["replicas"] for r in events if r["event"] == "capacity" and r["readback"]["ready"] == 4]
pids = {r["node_ip"]:r["pid"] for r in replicas}
source = """
from pathlib import Path
import json, os, ray
ray.init(address='auto')
@ray.remote(num_cpus=0,max_retries=0)
def records(app, pid):
    from pathlib import Path
    import os
    root=Path('/tmp')
    dirs=set()
    for f in list(root.glob('ride-rc-*/r/session_*/logs'))+list(root.glob('ray/session_*/logs')):
        if f.is_dir():dirs.add(f.resolve())
    for proc in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            args=proc.read_bytes().decode(errors='replace').split(chr(0))
        except OSError:continue
        for arg in args:
            if arg.startswith('--log_dir=') or arg.startswith('--log-dir='):
                p=Path(arg.split('=',1)[1])
                if str(p).startswith('/tmp/') and p.name=='logs':dirs.add(p)
    matched=set(); names=[]
    for directory in dirs:
        paths=list(directory.glob('serve/**/*'))
        paths.extend(directory.glob('worker-*-'+str(pid)+'.err'))
        paths.extend(directory.glob('worker-*-'+str(pid)+'.out'))
        for path in paths:
            if not path.is_file():continue
            if app in path.name:names.append(path.name)
            if not any(q in path.name for q in [app,'LLMServer','replica','worker-']):continue
            for line in path.read_text(errors='replace').splitlines():
                if app+'_LLMServer:qwen ' in line and (' four-' in line or ' edge-' in line) and ' -- POST ' in line:
                    matched.add(line)
    return dict(logs=sorted(matched),files=sorted(set(names)),node=ray.util.get_node_ip_address())
hosts=HOSTS
out=ray.get([records.options(resources={'node:'+h:.001}).remote(APP,PIDS[h]) for h in hosts])
print('ACCESS_RESULT',json.dumps(out))
""".replace("hosts=HOSTS","hosts="+repr([ip for _,ip in identity["nodes"]])).replace("APP,PIDS[h]", repr(app)+","+repr(pids)+"[h]")
name = "ride-v01-access-"+folder.name+"-"+str(time.time_ns())
submit(name, source)
while (status:=api("/api/jobs/"+name)["status"]) in ("PENDING","RUNNING"):
    time.sleep(2)
log=api("/api/jobs/"+name+"/logs")["logs"]
if status!="SUCCEEDED":raise RuntimeError(log[-800:])
data,=[json.loads(line[len("ACCESS_RESULT "):]) for line in log.splitlines() if line.startswith("ACCESS_RESULT ")]
print([(r['node'],len(r['files']),len(r['logs'])) for r in data])
(folder/"replica-access.json").write_text(json.dumps(dict(job=name,servers=data),indent=2)+"\n")
