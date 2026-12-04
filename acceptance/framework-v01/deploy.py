"""Submit an isolated, content-pinned framework acceptance application on the owned workspace."""
import base64,hashlib,json,re,sys
from pathlib import Path
d=Path(__file__).resolve().parent
prior=d.parent/"runs/v01-four-9455"
sys.path.insert(0,str(prior))
from access import deployment,submit,api,SESSION
import argparse
parser=argparse.ArgumentParser()
parser.add_argument("run")
parser.add_argument("--service",action="store_true",help="Keep the model and three Mod Jobs serving until scoped remove")
args=parser.parse_args()
run=args.run
if not re.fullmatch("framework[a-z0-9]{2,16}",run) or api("/api/version")["session_name"]!=SESSION:
    raise ValueError("Expected a fresh framework run ID in the approved workspace")
helper,rest=deployment(run).split("\ndriver=",1)
lock=json.loads((prior/"wheel-lock.json").read_text())
lock={k:v for k,v in lock.items() if not k.startswith("ride_control_plane-")}
wheels=list((d/"wheels").glob("*.whl"))
assert len(wheels)==3
release=json.loads((d/"release.json").read_text())
for artifact in wheels:
    if hashlib.sha256(artifact.read_bytes()).hexdigest()!=release["wheels"][artifact.name]["sha256"]:
        raise ValueError("Release wheel digest mismatch: "+artifact.name)
if hashlib.sha256((d/"contract.json").read_bytes()).hexdigest()!=release["contract_sha256"]:
    raise ValueError("Framework contract digest mismatch")
payload={p.name:base64.b64encode(p.read_bytes()).decode() for p in wheels}
helper=re.sub(r"    lock = .*?\n","    lock = "+repr(lock)+"\n",helper,count=1)
helper=helper.replace("        for wheel in wheels:",f"""        import base64
        for name,contents in {payload!r}.items():
            path=Path(folder)/name
            path.write_bytes(base64.b64decode(contents))
            wheels.append(path)
        for wheel in wheels:""")
member=(prior/"cluster_member.py").read_text().replace('get("GPU")==2','get("GPU")==4')
if args.service:
    member=member.replace('wait(lambda:(run/"finished").exists() or process.poll() is not None,5400)',
                          'while not (run/"finished").exists() and process.poll() is None: time.sleep(1)')
a=member.index("        def cfg(");b=member.index("    finally:\n        (run/",a)
driver=(d/"exercise.py").read_text()+"\n"+member[:a]+f"        framework(run,management,api,wait,serve_only={args.service!r})\n"+member[b:]
tail=rest[rest.index("\nrun_id="):].replace('{"10.72.2.73","10.72.1.90"}','{"10.72.2.73","10.72.1.90","10.72.0.168","10.72.5.59"}').replace("len(nodes)==2","len(nodes)==4")
# Fixed head placement enables the same scoped Dashboard origin throughout.
tail=tail.replace('import secrets','head=next(n["NodeID"] for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"]=="10.72.2.73")\nnodes.sort(key=lambda n:n!=head)\nimport secrets')
code=helper+"\ndriver="+repr(driver)+tail
(d/run).mkdir(exist_ok=True)
record=d/run/"submitted.sha256"
digest=hashlib.sha256(code.encode()).hexdigest()
if record.exists() and record.read_text().strip()!=digest:raise ValueError("Run ID already bound to other code")
record.write_text(digest+"\n")
print(submit("ride-v01-"+run,code))
