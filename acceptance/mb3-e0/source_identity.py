"""Match installed probes to the release tag and recover the submitted source digests."""
import ast,base64,gzip,hashlib,json,re,shlex,subprocess,sys,zlib
from pathlib import Path
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent/"runs/v01-four-9455"))
from jobs import api
digest=lambda b:hashlib.sha256(b).hexdigest()
ray=d.parents[2]/"ray-thunderagent-260"
tag="ray-2.60.0"
seen=json.loads((d/"e0policy02/effects.jsonl").read_text().splitlines()[0])["value"]
def git(*args):return subprocess.check_output(["git","-C",str(ray),*args])
result={"tag":tag,"tag_commit":git("rev-parse",tag+"^{}").decode().strip(),"files":{},"jobs":{}}
for mod,actual in seen.items():
    path="python/"+mod.replace(".","/")+".py"
    src=git("show",tag+":"+path)
    result["files"][path]=dict(installed=actual,tag=digest(src),matches=actual==digest(src))
for job in sys.argv[1:]:
    name="ride-v01-"+job
    command=api("/api/jobs/"+name)["entrypoint"]
    code=zlib.decompress(base64.b64decode(re.search(r"b64decode\('([^']+)'\)",shlex.split(command)[-1])[1]))
    if job in {"e0scale02","mb3bench01"}:
        (d/job/"submitted.py.gz").write_bytes(gzip.compress(code,mtime=0))
    nodes=ast.walk(ast.parse(code))
    item=dict(submission=name,source_sha256=digest(code))
    for n in nodes:
        if isinstance(n,ast.Assign) and isinstance(n.targets[0],ast.Name):
            if n.targets[0].id=="modules":
                item["modules"]={k:digest(v.encode()) for k,v in ast.literal_eval(n.value).items()}
            if n.targets[0].id=="driver":
                item["driver_sha256"]=digest(ast.literal_eval(n.value).encode())
    result["jobs"][job]=item
(d/"source-identity.json").write_text(json.dumps(result,indent=2)+"\n")
