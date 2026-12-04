"""Start one private Ray node per NPU resource reserved on the workspace's managed Ray."""
import base64
import contextlib
import fcntl
import glob
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

BASE=Path("/workspace/home/ride-production-260")
OWNER="myc-ride-prod-260"
GCS=18379
DASHBOARD=18675


def member(ip,scope,head,pod):
    import ray
    scope=Path(scope)
    if ray.util.get_node_ip_address()!=ip or socket.gethostname()!=pod["pod"]:
        raise RuntimeError("Wrong allocated workspace pod")
    devices=glob.glob("/dev/davinci[0-9]*")
    if len(devices)!=1 or len(ray.get_runtime_context().get_accelerator_ids().get("NPU",[]))!=1:
        raise RuntimeError("A unique NPU reservation is required")
    address=f"{head}:{GCS}"
    env={k:v for k,v in os.environ.items() if not k.startswith("RAY_")}
    env.update(PATH=str(BASE/"venv/bin")+os.pathsep+env["PATH"],RAY_AUTH_MODE="token",
               RAY_AUTH_TOKEN=(BASE/"management/ray.token").read_text().strip(),RAY_USAGE_STATS_ENABLED="0",
               RAY_TMPDIR="/tmp/r9460-"+scope.name[-8:],RAY_SERVE_ENABLE_HA_PROXY="0",
               RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",
               RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING="0",OMP_NUM_THREADS="1")
    temp=Path(env["RAY_TMPDIR"])
    temp.mkdir(mode=0o700,exist_ok=True)
    if temp.is_symlink() or temp.stat().st_uid!=os.getuid() or temp.stat().st_mode&0o077:raise ValueError("Unsafe private node logs directory")
    for port in (18381,18382,18383,18384,18385,18386,18387,18388,*( [GCS,DASHBOARD] if ip==head else [])):
        with socket.socket() as s:s.bind(("",port))
    cli=[str(BASE/"venv/bin/python"),"-m","ray.scripts.scripts","start","--block","--disable-usage-stats",
         "--node-ip-address="+ip,"--num-cpus=8","--num-gpus=0","--resources="+json.dumps({"NPU":1,"ride9460":1}),
         "--memory=64000000000","--object-store-memory=268435456","--min-worker-port=34100","--max-worker-port=34399",
         "--node-manager-port=18381","--object-manager-port=18382","--dashboard-agent-grpc-port=18383",
         "--dashboard-agent-listen-port=18384","--runtime-env-agent-port=18385","--metrics-export-port=18386",
         "--ray-client-server-port=18387"]
    if ip==head:
        cli.extend(["--head",f"--port={GCS}",f"--dashboard-port={DASHBOARD}","--dashboard-host=127.0.0.1","--include-dashboard=true"])
    else:
        deadline=time.monotonic()+90
        while time.monotonic()<deadline:
            with socket.socket() as s:
                s.settimeout(1)
                if s.connect_ex((head,GCS))==0:break
            if (scope/"stop").exists():return
            time.sleep(.5)
        cli.append("--address="+address)
    (scope/(ip+".json")).write_text(json.dumps(dict(ip=ip,pod=socket.gethostname(),host=pod["host"],uid=pod["uid"],device=devices[0],
            outer_npu=ray.get_runtime_context().get_accelerator_ids()["NPU"],private_gcs=address)))
    bash='source /usr/local/Ascend/ascend-toolkit/set_env.sh >/dev/null 2>&1; source /usr/local/Ascend/nnal/atb/set_env.sh >/dev/null 2>&1; exec "$@"'
    with (scope/(ip+".log")).open("a") as log:
        proc=subprocess.Popen(["bash","-c",bash,"ride-private",*cli],env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        try:
            while proc.poll() is None and not (scope/"stop").exists():time.sleep(1)
            if proc.poll() is not None:raise RuntimeError("Private node exited: "+str(proc.returncode))
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid,signal.SIGTERM)
                try:proc.wait(45)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid,signal.SIGKILL)
                    proc.wait()


def main():
    import ray
    from ray.util.placement_group import placement_group,remove_placement_group
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
    scope=BASE/"runs"/sys.argv[1]
    if scope.parent!=BASE/"runs" or not scope.is_dir():raise ValueError("Invalid scope")
    if ray.__version__!="2.48.0":raise RuntimeError("Outer platform identity changed")
    ray.init(address="auto",namespace="ride9460-owner")
    bound=json.loads((scope/"topology.json").read_text())
    nodes=bound["nodes"];head=bound["head"]
    if {n["NodeManagerAddress"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU")==1}!=set(nodes):
        raise ValueError("Four-node workspace identity changed")
    with (BASE/"owner.lock").open("a") as guard:
        fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        ordered=[head,*sorted(set(nodes)-{head})]
        pg=placement_group([{"CPU":8,"NPU":1,"memory":64000000000,"node:"+ip:.001} for ip in ordered],strategy="STRICT_SPREAD")
        tasks=[]
        try:
            ray.get(pg.ready(),timeout=90)
            task=ray.remote(num_cpus=8,resources={"NPU":1},memory=64000000000,max_retries=0)(member)
            for i,ip in enumerate(ordered):
                schedule=PlacementGroupSchedulingStrategy(placement_group=pg,placement_group_bundle_index=i)
                tasks.append(task.options(scheduling_strategy=schedule).remote(ip,str(scope),head,nodes[ip]))
            while not (scope/"stop").exists():
                done,_=ray.wait(tasks,num_returns=1,timeout=2)
                if done and not (scope/"stop").exists():
                    ray.get(done)
                    raise RuntimeError("Private worker unexpectedly returned")
        finally:
            (scope/"stop").touch()
            if tasks:ray.wait(tasks,num_returns=len(tasks),timeout=60)
            remove_placement_group(pg)
            ray.shutdown()


if __name__=="__main__":main()
