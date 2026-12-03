from pathlib import Path
import sys
d=Path(__file__).resolve().parent
helper=(d/"first_request.py").read_text().split('driver = """')[0].replace("def run(code):","def run(code, role, run_id, token):").replace("env.update(PYTHONPATH=", "env.update(RAY_AUTH_MODE='token',RAY_AUTH_TOKEN=token,RIDE_ROLE=role,RIDE_RUN=run_id,PYTHONPATH=")
helper=helper.replace('sorted(source.glob("*.whl"))','sorted(w for w in source.glob("*.whl") if not w.name.startswith("ride_control_plane-") or "+ridev01.2-" in w.name)')
driver=(d/"cluster_member.py").read_text()
tail="""
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
ray.init(address='auto')
allowed={"10.72.2.73","10.72.1.90"}
nodes=sorted(n["NodeID"] for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"] in allowed and n["Resources"].get("GPU")==1)
import secrets
token=secrets.token_hex(32)
assert len(nodes)==2,nodes
task=ray.remote(num_cpus=4,num_gpus=1,max_retries=0)(run)
tasks=[task.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(driver,'head' if i==0 else 'worker',run_id,token) for i,node in enumerate(nodes)]
print('RESULTS',ray.get(tasks))
"""
(d/"cluster_job.py").write_text(helper+"\ndriver="+repr(driver)+"\nrun_id="+repr(sys.argv[1])+"\n"+tail)
