"""Local CPU-only Ray 2.60.0 HTTP smoke for isolated proxy settings; no model qualification."""
import json,os,tempfile,socket
os.environ['RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING']='0'
os.environ['RAY_SERVE_ENABLE_HA_PROXY']='0'
os.environ.pop('RAY_ADDRESS',None)
import ray
from ray import serve
from ray.util.state import list_actors
def snapshot(actor):
 import os,ray
 from ray.serve._private.constants import RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING as switch
 return dict(environment=os.getenv('RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING'),constant=switch,actor=ray.get_runtime_context().get_actor_id(),handles=[h.init_options._prefer_local_routing for h in actor.proxy_router.handles.values() if h.is_initialized])
@serve.deployment
class Echo:
 def __call__(self):return "observed"
def free():
 sock=socket.socket();sock.bind(('127.0.0.1',0));port=sock.getsockname()[1];sock.close();return port
with tempfile.TemporaryDirectory(prefix='p4proxy-',dir='/tmp') as temp:
 port=free()
 ray.init(address='local',include_dashboard=True,dashboard_host='127.0.0.1',dashboard_port=free(),_node_ip_address='127.0.0.1',_temp_dir=temp,num_cpus=2,log_to_driver=False)
 try:
  import urllib.request
  for mode in (0,1,0):
   serve.start(proxy_location='HeadOnly',http_options={'host':'127.0.0.1','port':port},controller_options={'runtime_env':{'env_vars':{'RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING':str(mode),'RAY_SERVE_ENABLE_HA_PROXY':'0'}}})
   serve.run(Echo.bind(),name='modecheck')
   with urllib.request.urlopen('http://127.0.0.1:'+str(port)+'/') as r: assert r.read()==b'observed'
   row,=[r for r in list_actors(filters=[('state','=','ALIVE')]) if r.class_name=='ProxyActor' and r.ray_namespace=='serve']
   h=ray.get_actor(row.name,namespace='serve')
   actual=ray.get(h.__ray_call__.remote(snapshot))
   print(json.dumps(dict(mode=mode,actual=actual)),flush=True)
   assert actual['constant']==bool(mode) and actual['handles']==[bool(mode)]
   serve.delete('modecheck');serve.shutdown()
 finally:ray.shutdown()
