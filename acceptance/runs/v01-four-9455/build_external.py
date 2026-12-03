from pathlib import Path
import sys
d=Path(__file__).resolve().parent
s=(d/"cluster_member.py").read_text()
start=s.index("        def cfg(")
end=s.index("    finally:\n        (run/",start)
s=s[:start]+"        exercise(run,management,api,wait)\n"+s[end:]
s=(d/"external_mod.py").read_text()+"\n"+s.replace('get("GPU")==2','get("GPU")==1')
compile(s,'external','exec')
helper=(d/"first_request.py").read_text().split('driver = """')[0].replace('def run(code):','def run(code,run_id):').replace('env.update(PYTHONPATH=', 'env.update(RIDE_ROLE="head",RIDE_RUN=run_id,RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=__import__("secrets").token_hex(32),PYTHONPATH=')
helper=helper.replace('sorted(source.glob("*.whl"))','sorted(w for w in source.glob("*.whl") if not w.name.startswith(("vllm_hust_","ride_control_plane-","ride_queue_")) or any(k in w.name for k in ("ride_control_plane-0.3.4+ridev01.3-","ride_queue_activation_example-0.1.0+","vllm_hust_thunderagent_controller-0.1.5+")))')
tail="\nray.init(address='auto')\nray.get(ray.remote(num_cpus=4,num_gpus=1,max_retries=0,resources={'node:10.72.0.168':0.001})(run).remote(driver,"+repr(sys.argv[1])+"))\n"
(d/"external_job.py").write_text(helper+"\ndriver="+repr(s)+tail)
