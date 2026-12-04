import base64, hashlib,json,re,sys
from pathlib import Path
d=Path(__file__).resolve().parent
prior=d.parent/"runs/v01-four-9455"
sys.path.insert(0,str(prior))
from workspace_lifecycle import deployment,submit,api,SESSION
run=sys.argv[1]
assert re.fullmatch("actorsmoke[a-z0-9]+",run) and api("/api/version")["session_name"]==SESSION
helper=deployment(run).split("\ndriver=",1)[0]
lock=json.loads((prior/"wheel-lock.json").read_text())
lock={k:v for k,v in lock.items() if not k.startswith(("ride_control_plane-","ride_instance_controller-"))}
wheels={p.name:base64.b64encode(p.read_bytes()).decode() for p in sorted((d/"wheels").glob("*.whl"))}
assert len(wheels)==2
helper=re.sub(r"    lock = .*?\n","    lock = "+repr(lock)+"\n",helper,count=1)
helper=helper.replace("        for wheel in wheels:",f"""        import base64
        for name,contents in {wheels!r}.items():
            w=Path(folder)/name
            w.write_bytes(base64.b64decode(contents))
            wheels.append(w)
        for wheel in wheels:""")
member=(prior/"cluster_member.py").read_text().replace('get("GPU")==2','get("GPU")==1')
a=member.index("        def cfg(")
b=member.index("    finally:\n        (run/",a)
driver=(d/"wheel_smoke.py").read_text()+"\n"+member[:a]+"        exercise_wheel(run,management,api,wait)\n"+member[b:]
tail="""\nimport secrets
ray.init(address='auto')
task=ray.remote(num_cpus=4,num_gpus=1,resources={'node:10.72.0.168':0.001},max_retries=0)(run)
print(ray.get(task.remote(driver,'head',run_id,secrets.token_hex(32))))
"""
print(submit("ride-v01-"+run,helper+"\ndriver="+repr(driver)+"\nrun_id="+repr(run)+tail))
