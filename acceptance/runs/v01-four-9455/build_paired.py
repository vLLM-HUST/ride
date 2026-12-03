import sys
from pathlib import Path
d=Path(__file__).resolve().parent
s=(d/'first_request.py').read_text().split('driver = """')[0]
s=s.replace('env.update(PYTHONPATH=','env.update(RIDE_INDEX='+repr(sys.argv[1])+',RIDE_RUN='+repr(sys.argv[2])+',PYTHONPATH=')
s=s.replace('sorted(source.glob("*.whl"))','sorted(w for w in source.glob("*.whl") if not w.name.startswith(("vllm_hust_","ride_control_plane-","ride_queue_")) or any(k in w.name for k in ("ride_control_plane-0.3.4+ridev01.3-","ride_queue_activation_example-0.1.0+","vllm_hust_thunderagent_controller-0.1.5+")))')
code=(d/'paired.py').read_text();compile(code,'paired','exec')
s+='driver='+repr(code)+'\nray.init(address="auto")\nray.get(ray.remote(num_cpus=4,num_gpus=1,max_retries=0,resources={'+repr('node:'+sys.argv[3])+':0.001})(run).remote(driver))\n'
(d/(sys.argv[2]+'.py')).write_text(s)
