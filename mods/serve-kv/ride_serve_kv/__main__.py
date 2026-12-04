import sys,time
import ray
from ride.sdk import load_configuration
from . import CacheOwner,name,NAMESPACE
cfg=load_configuration(*sys.argv[1:],role="serve-kv")
ray.init(address="auto",namespace=NAMESPACE)
actor=ray.remote(num_cpus=0,max_restarts=0)(CacheOwner).options(name=name(cfg),scheduling_strategy=
    ray.util.scheduling_strategies.NodeAffinitySchedulingStrategy(ray.get_runtime_context().get_node_id(),False)).remote(cfg)
while True:
    ray.get(actor.observe.remote())
    time.sleep(5)
