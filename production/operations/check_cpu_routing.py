"""Compare single HTTP ingress on two private logical CPU Ray nodes, using distinct actor IDs."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import secrets
import socket
import tempfile
import urllib.request


def check(mode, path):
    os.environ["RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING"]=str(mode)
    os.environ["RAY_AUTH_TOKEN"]=secrets.token_hex(32)
    from ray import serve
    import ray
    from ray.cluster_utils import Cluster
    if ray.__version__!="2.60.0":
        raise ValueError("This probe targets Ray 2.60.0")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port=sock.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="rr-",dir="/tmp") as folder:
        cluster=Cluster()
        try:
            cluster.add_node(num_cpus=1,num_gpus=0,node_ip_address="127.0.0.1",
                             include_dashboard=False,temp_dir=folder)
            cluster.add_node(num_cpus=1,num_gpus=0,node_ip_address="127.0.0.1")
            ray.init(address=cluster.address,log_to_driver=False)
            serve.start(http_options={"host":"127.0.0.1","port":port,"location":"HeadOnly"})
            @serve.deployment(num_replicas=2,max_replicas_per_node=1,ray_actor_options={"num_cpus":0.25})
            class Echo:
                def __call__(self):
                    ctx=ray.get_runtime_context()
                    return {"node":ctx.get_node_id(),"actor":ctx.get_actor_id()}
            serve.run(Echo.bind(),name="ride-route-probe")
            origins=urllib.request.build_opener(urllib.request.ProxyHandler({}))
            url=f"http://127.0.0.1:{port}/"
            rows=[]
            for i in range(48):
                with origins.open(url,timeout=20) as response:
                    rows.append(dict(index=i,**json.load(response)))
            counts=Counter(row["node"] for row in rows)
            path.write_text(json.dumps(dict(scope="two logical nodes on one CPU Mac; synthetic Echo",ray=ray.__version__,
                           policy_flag=mode,rows=rows,counts=counts),indent=2)+"\n")
            if len(counts)!=(1 if mode else 2):
                raise RuntimeError("Single-ingress observed routing differs from expected behavior")
            print(dict(counts))
        finally:
            if ray.is_initialized():
                serve.shutdown()
                ray.shutdown()
            cluster.shutdown()


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("mode",type=int,choices=[0,1])
    p.add_argument("output",type=Path)
    args=p.parse_args()
    check(args.mode,args.output)
