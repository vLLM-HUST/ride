"""Reuse the verified dedicated two-worker bootstrap, staging exact source bytes."""
import json,sys
from pathlib import Path
d=Path(__file__).resolve().parent
repo=d.parents[1]
prior=repo/"acceptance/runs/v01-four-9455"
sys.path.insert(0,str(prior))
from workspace_lifecycle import deployment,submit,api,SESSION
run_id=sys.argv[1]
assert run_id.isalnum() and api("/api/version")["session_name"]==SESSION
base=deployment(run_id)
helper,tail=base.split("\ndriver=",1)
tail=tail[tail.index("\nrun_id="):]
modules={"ride/sdk/serve_capacity.py": repo/"src/ride/sdk/serve_capacity.py","instance_controller/serve_actor.py":repo.parent/"instance-controller/src/instance_controller/serve_actor.py"}
bench=run_id.startswith("mb3bench")
if bench:
    for mod in ["policy","serve_demand"]:
        modules[f"instance_controller/{mod}.py"]=repo.parent/f"instance-controller/src/instance_controller/{mod}.py"
    modules["mb3_programs.py"]=repo/"benchmarks/v01/programs.py"
source={k:v.read_text() for k,v in modules.items()}
helper=helper.replace("        patch=",f"        modules={source!r}\n        for n,s in modules.items():\n            path=lib/n\n            path.parent.mkdir(parents=True,exist_ok=True)\n            path.write_text(s)\n        patch=")
member=(prior/"cluster_member.py").read_text()
a=member.index("        import urllib.request,hashlib")
b=member.index("    finally:\n        (run/",a)
member=member[:a]+"        exercise(run,wait)\n"+member[b:]
if bench:
    import hashlib
    gate=json.loads((d/"e0scale02/audit.json").read_text())
    assert gate["status"]=="PASS"
    plan=json.loads((d/"bench-plan.json").read_text())
    traces={k:(d/f"trace-{k}.jsonl").read_text() for k in plan["trace_hashes"]}
    assert all(hashlib.sha256(v.encode()).hexdigest()==plan["trace_hashes"][k] for k,v in traces.items())
    helper=helper.replace('env.update(RAY_AUTH_MODE=', 'env.update(RAY_SERVE_HTTP_PROXY_CALLBACK_IMPORT_PATH="instance_controller.serve_demand.middleware",RAY_AUTH_MODE=')
    driver="PLAN="+repr(plan)+"\nTRACES="+repr(traces)+"\n"+(d/"bench.py").read_text()+"\n"+member
else:
    driver=(d/"exercise.py").read_text()+"\n"+member
print(submit("ride-v01-"+run_id,helper+"\ndriver="+repr(driver)+tail))
