"""Linux head-node CLI for the RIDE native deployment adapter."""
import argparse
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent


def encoded(obj):
    return (json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(encoded(data))
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def read(path):
    return json.loads(path.read_bytes())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def require(ok, message):
    if not ok:
        raise ValueError(message)


def inventory(c):
    require(re.fullmatch(r"[a-z][a-z0-9-]{0,28}", c["id"]), "invalid cluster id")
    require(c["mode"] in ("dedicated", "existing"), "unknown ownership mode")
    root = c["root"]
    require(re.fullmatch(r"/(?:[a-zA-Z0-9_-]+/)+[a-zA-Z0-9_-]+", root) and
            Path(root).name == c["id"], "absolute per-cluster directory required")
    nodes = c["nodes"]
    require(len(nodes) >= 2 and [n["role"] for n in nodes] == ["head"] + ["worker"]*(len(nodes)-1),
            "inventory must start with one head followed by workers")
    addresses = [str(ipaddress.IPv4Address(n["ip"])) for n in nodes]
    require(len(set(addresses)) == len(nodes), "duplicate node address")
    for n in nodes:
        require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", n["ssh"]), "invalid SSH alias")
        require(type(n["devices"]) is int and n["devices"] > 0, "positive device count required")
    ports = [c["ports"][key] for key in ("gcs","dashboard","serve","management")]
    require(all(type(p) is int and 1024 <= p <= 65535 for p in ports) and len(set(ports)) == 4, "invalid ports")
    m = c["model"]
    require(re.fullmatch(r"[a-f0-9]{40}", m["revision"]), "model repository commit required")
    require(all(type(m[k]) is int and m[k] > 0 for k in ("tp", "replicas")), "invalid capacity")
    require(sum(n["devices"]//m["tp"] for n in nodes) >= m["replicas"], "insufficient per-node capacity")
    require(c["hardware"] in ("nvidia","ascend910b"), "unknown accelerator")
    require(re.fullmatch(r"/[a-zA-Z0-9_./-]+", c["runtime_python"]), "absolute interpreter required")
    return nodes


def execute(argv, **kwargs):
    return subprocess.run(argv, check=True, **kwargs)


def discover(nodes, run):
    profiles = []
    for index, n in enumerate(nodes):
        target = n["ssh"]
        require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*",target),"invalid SSH destination")
        with (run/f"ssh-{index}.stderr").open("w") as err:
            result = execute(["ssh","-oBatchMode=yes","-oStrictHostKeyChecking=yes","-oConnectTimeout=8",
                              target,"python3 -"], input=(HERE/"probe.py").read_bytes(), stdout=subprocess.PIPE, stderr=err)
        data = json.loads(result.stdout)
        write(run/f"node-{index}.json", data)
        profiles.append(data)
    return profiles


def check_profiles(c, profiles):
    require(len(profiles) == len(c["nodes"]), "incomplete discovery")
    mid = [p["machine_id"] for p in profiles]
    require(all(mid) and len(set(mid)) == len(mid), "missing or duplicate machine identities")
    for n, p in zip(c["nodes"],profiles):
        require(p["system"] == "Linux" and p["arch"] == c["arch"], "OS/architecture mismatch")
        release = dict(l.split("=",1) for l in p["os_release"].splitlines() if "=" in l)
        require(release["ID"].strip('"') == c["os_id"] and release["VERSION_ID"].strip('"') == c["os_version"], "OS release mismatch")
        addresses = [a["local"] for nic in json.loads(p["network"]["out"]) for a in nic["addr_info"]]
        require(n["ip"] in addresses, "SSH destination does not own expected Ray IP")
        if c["hardware"] == "nvidia":
            require(len(p["gpu"]) == n["devices"] and all(g[2] == c["device_name"] and g[4] == n.get("driver",c.get("driver")) for g in p["gpu"]), "GPU count, SKU or driver mismatch")
        else:
            require(p["npu_health"] and p["npu_health"]["rc"] == 0 and "910B" in p["npu_health"]["out"], "910B identity unavailable")
            require(p["cann"] and c["cann_version"] in p["cann"], "CANN compatibility not established")


def render(c, src, state):
    root = Path(c["root"])
    name = c["id"]
    ip = c["nodes"][0]["ip"]
    ports = c["ports"]
    app = "ride-v01-"+name
    endpoint = f"http://{ip}:{ports['serve']}/{app}"
    m = c["model"]
    model = {"model_loading_config":{"model_id":m["id"],"model_source":str(root/("model-"+m["revision"]))},
             "deployment_config":{"num_replicas":m["replicas"],"autoscaling_config":None},
             "engine_kwargs":{"tensor_parallel_size":m["tp"],"distributed_executor_backend":"ray"}}
    for key in ("max_model_len","gpu_memory_utilization"):
        if key in m: model["engine_kwargs"][key]=m[key]
    config = {"id":app,"endpoint":endpoint,"external_scaler_enabled":bool(c.get("instance_controller",{}).get("enabled")),"args":{"llm_configs":[model],"ingress_deployment_config":{"num_replicas":1,"autoscaling_config":None}}}
    lock = (src/c["lock"]).resolve()
    require(digest(lock.read_bytes()) == c["lock_sha256"], "environment lock digest mismatch")
    model_sha = digest(encoded(config))
    filename = "serve-"+model_sha+".json"
    write(state/filename,config)
    files = [{"source":str(state/filename),"name":filename}]
    controllers = []
    for item in c["mods"]:
        entry = dict(item["spec"])
        path = (src/item["configuration"]).resolve()
        sha = digest(path.read_bytes())
        require(sha == item["sha256"], "Mod configuration digest mismatch")
        dest = "mod-"+sha+".json"
        files.append({"source":str(path),"name":dest})
        entry.update(configuration=str(root/dest),configuration_sha256=sha,model_service=app,backend=endpoint)
        controllers.append(entry)
    pin = {"node:"+ip:0.001}
    plan = {"schema":"ride.deployment/v1","name":name,"ray":{"mode":"existing","address":f"http://{ip}:{ports['dashboard']}"},
            "management":{"endpoint":f"http://{ip}:{ports['management']}","listen":f"{ip}:{ports['management']}",
                          "state_file":str(root/("management-"+model_sha[:12]+".json")), "resources":pin},
            "model_services":[{"type":"ray-serve-llm","id":app,"model":m["id"],"endpoint":endpoint,"resources":pin,
                               "configuration":str(root/filename),"configuration_sha256":model_sha}],
            "controllers":controllers}
    backend = "cuda" if c["hardware"]=="nvidia" else "npu"
    hosts = {}
    for i,n in enumerate(c["nodes"]):
        head = f"--head --port={ports['gcs']} --dashboard-host={ip} --dashboard-port={ports['dashboard']}"
        args = head if i == 0 else f"--address={ip}:{ports['gcs']}"
        check = ("import ray, torch; " + ("import torch_npu; " if backend=="npu" else "") +
                 f"assert ray.__version__=='2.60.0'; assert torch.{backend}.device_count()=={n['devices']}; " +
                 f"assert all(torch.ones(1,device='{backend}:'+str(i)).item()==1 for i in range({n['devices']}))")
        hosts["node"+str(i)] = {"ansible_host":n["ssh"],"node_ip":n["ip"],"ray_arguments":args,"device_check":check}
    variables = dict(ride_root=str(root),cluster_id=name,head_ip=ip,gcs_port=ports["gcs"],unit="ride-"+name+".service",
                     unit_dir="{{ ansible_env.HOME }}/.config/systemd/user",runtime_python=c["runtime_python"],config_files=files,
                     lock_source=str(lock),model_repo=m["repo"],model_revision=m["revision"],ansible_ssh_common_args="-o StrictHostKeyChecking=yes -o BatchMode=yes")
    write(state/"hosts.json",{"all":{"hosts":hosts,"vars":variables}})
    write(state/"deployment.json",plan)
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices="discover plan prepare provision deploy apply status verify logs add-node uninstall upgrade rollback scale fault-replica fault-worker".split())
    parser.add_argument("inventory",type=Path)
    parser.add_argument("--component", default="ray")
    parser.add_argument("--known-hosts",type=Path,default=Path.home()/".ssh/known_hosts")
    parser.add_argument("--assets",type=Path)
    parser.add_argument("--model-asset")
    parser.add_argument("--target",type=int)
    args=parser.parse_args()
    os.umask(0o077)
    c=read(args.inventory)
    if c.get("image"):
        from image_cluster import main as image_main
        assets=(args.assets or args.inventory.parent).resolve()
        model_asset=args.model_asset or c["model"]["revision"]
        extra=([args.component] if args.action=="logs" else [str(args.target)] if args.action=="scale" and args.target else [])
        return image_main(args.action,c,args.inventory,args.known_hosts.resolve(),assets,model_asset,extra)
    nodes=c["nodes"] if args.action=="discover" else inventory(c)
    require(re.fullmatch(r"[a-z][a-z0-9-]{0,28}", c["id"]), "invalid cluster id")
    root=Path(c["root"])
    state=Path.home()/".local/state/ride-baremetal"/c["id"]
    state.mkdir(parents=True,exist_ok=True)
    with (state/"operator.lock").open("a+") as mutex:
        fcntl.flock(mutex,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run=state/"runs"/(time.strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8])
        run.mkdir(parents=True)
        print("Evidence:",run,flush=True)
        with (run/"commands.log").open("w") as log:
            def call(*argv):
                argv=list(map(str,argv))
                print(json.dumps(argv),file=log,flush=True)
                result=subprocess.run(argv,stdout=log,stderr=subprocess.STDOUT)
                require(result.returncode==0, f"{argv[0]} exited {result.returncode}; see {log.name}")
            def play(filename):
                call("ansible-playbook","-i",state/"hosts.json",HERE/filename)
            marker=state/"owner.json"
            binding={"mode":c["mode"],"root":str(root),"head":nodes[0],"ports":c["ports"],"hardware":c["hardware"],"lock":c["lock_sha256"]}
            if marker.exists():
                require(read(marker)==binding, "cluster ownership or head identity changed")
            if args.action in ("discover","plan","prepare","provision","apply","add-node","upgrade","deploy"):
                profiles=discover(nodes,run)
                if args.action=="discover": return
                check_profiles(c,profiles)
            owner_path=state/"owner-id.json"
            if not owner_path.exists(): write(owner_path,uuid.uuid4().hex)
            plan=render(c,args.inventory.resolve().parent,state)
            hosts=read(state/"hosts.json")
            hosts["all"]["vars"]["owner_id"]=read(owner_path)
            write(state/"hosts.json",hosts)
            current=state/"current.json"
            frozen=state/"plans"/(digest(encoded(plan))+".json")
            write(frozen,plan)
            if args.action in ("apply","deploy") and current.exists():
                require(read(current)==str(frozen),"use upgrade for a changed application")
            if args.action=="plan":
                print(frozen)
                return
            python=root/"env/bin/python"
            def ride(action, path):
                call(python,"-m","ride.deployment",action,path,state/"journals"/(path.stem+"-"+str(read(state/"generation.json"))))
            def service(path):
                ride("validate",path)
                call(python,HERE/"live.py","proxy",str(path),str(args.inventory.resolve()))
                ride("up",path)
                call(python,HERE/"live.py","verify",str(path),str(args.inventory.resolve()))
            action=args.action
            if action in ("apply","prepare","provision","add-node","deploy","upgrade"):
                if not marker.exists(): write(marker,binding)
                if not (state/"generation.json").exists(): write(state/"generation.json",0)
            membership=state/"members.json"
            if membership.exists():
                known=read(membership)
                require(all(n in nodes for n in known),"previous member missing or changed")
                if action not in ("add-node","apply","plan","discover"):
                    require(known==nodes,"use add-node or apply for membership changes")
            if action in ("apply","prepare","add-node","upgrade"):
                play("site.yml")
                if action=="prepare": return
            if action in ("apply","provision","add-node"):
                if c["mode"]=="dedicated": play("cluster.yml")
                call(python,HERE/"live.py","nodes",frozen,args.inventory.resolve())
                write(membership,nodes)
                if action in ("provision","add-node"): return
            previous=state/"previous.json"
            if action in ("apply","deploy"):
                require(not current.exists() or read(current)==str(frozen),"use upgrade for a changed application")
                service(frozen)
                write(current,str(frozen))
            elif action in ("upgrade","rollback"):
                require(current.exists(),"no active revision")
                old=Path(read(current))
                target=frozen if action=="upgrade" else Path(read(previous))
                require(old!=target,"same revision")
                ride("stop",old)
                call(python,HERE/"live.py","retired",old,args.inventory.resolve())
                write(state/"generation.json",read(state/"generation.json")+1)
                write(previous,str(old))
                service(target)
                write(current,str(target))
            elif action in ("status","verify","logs","uninstall"):
                require(marker.exists(),"no ownership record")
                active=Path(read(current)) if current.exists() else frozen
                if action=="status": ride("status",active)
                elif action=="verify": call(python,HERE/"live.py","verify",active,args.inventory.resolve())
                elif action=="logs":
                    if args.component=="ray":
                        require(c["mode"]=="dedicated","external Ray logs are managed by its owner")
                        call("ansible","all","-i",state/"hosts.json","-m","command","-a","journalctl --user -u ride-"+c["id"]+" -n 100 --no-pager")
                    else: call(python,HERE/"live.py","logs",active,args.inventory.resolve(),args.component)
                else:
                    ride("stop",active)
                    call(python,HERE/"live.py","retired",active,args.inventory.resolve())
                    if c["mode"]=="dedicated": play("stop.yml")
                    current.unlink(missing_ok=True)
                    write(state/"generation.json",read(state/"generation.json")+1)
            print("Receipt:",log.name)


if __name__=="__main__":
    try: main()
    except (KeyError,ValueError,OSError,subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
