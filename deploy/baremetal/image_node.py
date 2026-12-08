"""User-owned native engine environment and Ray service on one inventoried node."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import sys
import time
import zipfile


def checked(*args, **options):
    return subprocess.run(list(map(str,args)),check=True,**options)


def sandbox(root, fs, config, command):
    # Keep model snapshots and service state accessible at identical paths on all nodes.
    mount_parent="/"+root.parts[1]
    if mount_parent not in ("/home","/srv","/mnt","/opt"):raise ValueError("Use a dedicated writable deployment directory")
    args=["bwrap","--ro-bind",str(fs),"/","--proc","/proc","--dev","/dev","--ro-bind","/sys","/sys","--tmpfs",mount_parent,"--tmpfs","/run",
          "--bind",str(root),str(root),"--bind",str(root/"tmp"),"/tmp","--bind","/dev/shm","/dev/shm",
          "--ro-bind","/etc/resolv.conf","/etc/resolv.conf","--ro-bind","/etc/hosts","/etc/hosts",
          "--chdir",str(root),"--dir","/run/ride-driver"]
    for dev in sorted(Path("/dev").glob("nvidia*")):
        if dev.is_char_device() or dev.name=="nvidia-caps": args.extend(["--dev-bind",str(dev),str(dev)])
    libraries=subprocess.check_output(["nvidia-container-cli","list","--libraries"],text=True).splitlines()
    for lib in libraries:
        path=Path(lib)
        if not path.is_file():continue
        names={path.name}
        for link in path.parent.glob(path.name.split(".so")[0]+".so*"):
            if link.is_symlink() and link.resolve()==path.resolve():names.add(link.name)
        for name in sorted(names):
            args+=["--ro-bind",str(path),"/run/ride-driver/"+name]
    import ctypes
    driver=ctypes.CDLL("libcuda.so.1")
    version=ctypes.c_int()
    if driver.cuDriverGetVersion(ctypes.byref(version))!=0: raise RuntimeError("Host CUDA driver query failed")
    driver_path="/run/ride-driver" if version.value>=config["image"]["cuda_api"] else "/usr/local/cuda/compat:/run/ride-driver"
    env=dict(os.environ)
    env.update(HOME=str(root),TMPDIR="/tmp",RAY_USAGE_STATS_ENABLED="0",VLLM_NO_USAGE_STATS="1",
               RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",
               RAY_SERVE_ENABLE_HA_PROXY="0",RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=(root/"ray.token").read_text().strip(),
               PATH=str(root/"bin")+":/usr/local/cuda/bin:/usr/local/bin:/usr/bin:/bin",PYTHONPATH=str(root/"site"),
               LD_LIBRARY_PATH=driver_path+":/usr/local/cuda/lib64",OMP_NUM_THREADS="1",OPENBLAS_NUM_THREADS="1",
               HF_HUB_OFFLINE="1",NO_PROXY="*",no_proxy="*")
    return checked(*args,"--",*command,env=env)


def install(root):
    target=root/"site"
    target.mkdir(exist_ok=True)
    wheels=root/"overlay"
    lock=json.loads((wheels/"manifest.json").read_text())
    expected=hashlib.sha256((wheels/"manifest.json").read_bytes()).hexdigest()
    stamp=target/".installed"
    if stamp.exists():
        if stamp.read_text()!=expected:raise ValueError("Overlay conflict; stage a new release")
        return
    for name,h in lock.items():
        p=wheels/name
        if hashlib.sha256(p.read_bytes()).hexdigest()!=h: raise ValueError("Wheel integrity: "+name)
        with zipfile.ZipFile(p) as z:
            for i in z.infolist():
                d=Path(z.extract(i,target))
                if i.external_attr>>16 & 0o111 and d.is_file():d.chmod(0o755)
    ingress=target/"ray/llm/_internal/serve/core/ingress/ingress.py"
    text=ingress.read_text()
    old="async with timeout(timeout_duration):"
    new="async with timeout(None if timeout_duration == -1 else timeout_duration):"
    if text.count(old)==1:ingress.write_text(text.replace(old,new))
    if hashlib.sha256(ingress.read_bytes()).hexdigest()!="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10":
        raise ValueError("Qualified ingress patch differs")
    bin_dir=root/"bin"
    bin_dir.mkdir(exist_ok=True)
    for name,body in {"ray":"exec python3 -m ray.scripts.scripts \"$@\""}.items():
        script=bin_dir/name;script.write_text("#!/bin/sh\n"+body+"\n");script.chmod(0o700)
    stamp.write_text(expected)


def supervisor(root, *args):
    env=dict(os.environ,PYTHONPATH=str(root/"site"))
    return checked("/usr/bin/python3","-m","supervisor.supervisorctl","-c",root/"supervisord.conf",*args,env=env)


def main():
    os.umask(0o077)
    action,root_arg,*remaining=sys.argv[1:]
    root=Path(root_arg).resolve()
    cfg=json.loads((root/"cluster.json").read_text())
    fs=root/"engine"
    node=json.loads((root/"node.json").read_text())
    if action=="mount":
        image=root/"engine.sqfs"
        from hashlib import sha256
        stamp=root/"image-verified.json"
        expected=(root/"engine.sha256").read_text().split()[0]
        local=[expected,image.stat().st_size,image.stat().st_mtime_ns]
        if not stamp.exists() or json.loads(stamp.read_text())!=local:
            sha=sha256()
            with image.open("rb") as stream:
                for block in iter(lambda:stream.read(4<<20),b""):sha.update(block)
            if sha.hexdigest()!=expected:raise ValueError("Rootfs digest mismatch")
            stamp.write_text(json.dumps(local))
        if not os.path.ismount(fs):
            fs.mkdir(exist_ok=True)
            libs=[root/"fuse"/d/"x86_64-linux-gnu" for d in ("usr/lib","lib")]
            checked(root/"fuse/usr/bin/squashfuse",image,fs,env=dict(os.environ,LD_LIBRARY_PATH=":".join(map(str,libs))))
        if not os.path.ismount(fs):raise RuntimeError("Rootfs mount unavailable")
    elif action=="prepare":
        model_path=root/"models"/cfg["model"]["revision"]
        manifest=json.loads((model_path/"snapshot.json").read_text())
        if manifest["revision"]!=cfg["model"]["revision"] or manifest["repo"]!=cfg["model"]["repo"]:
            raise ValueError("Model revision mismatch")
        for filename,expected in manifest["files"].items():
            path=model_path/filename
            if path.parent!=model_path:raise ValueError("Invalid snapshot member")
            h=hashlib.sha256() if len(expected)==64 else hashlib.sha1(f"blob {path.stat().st_size}\0".encode())
            with path.open("rb") as stream:
                for block in iter(lambda:stream.read(4<<20),b""):h.update(block)
            if h.hexdigest()!=expected:raise ValueError("Model content mismatch: "+filename)
        install(root)
        (root/"tmp").mkdir(exist_ok=True)
        sandbox(root,fs,cfg,["python3","-c",'import json,ray,torch,vllm; print(json.dumps(dict(ray=ray.__version__,engine=vllm.__version__,torch=torch.__version__,device=torch.cuda.get_device_name(),value=torch.ones(1,device="cuda").item()))); assert ray.__version__=="2.60.0" and vllm.__version__=='+repr(cfg["image"]["engine"])])
    elif action=="exec":sandbox(root,fs,cfg,remaining)
    elif action=="ray":
        ports=cfg["ports"]
        head=cfg["nodes"][0]["ip"]
        args=["python3","-m","ray.scripts.scripts","start","--block","--node-ip-address="+node["ip"],
              "--num-cpus=4","--num-gpus=1","--object-store-memory=536870912","--memory=8589934592",
              "--min-worker-port=25100","--max-worker-port=25399"]
        if node["role"]=="head":
            args+=["--head","--port="+str(ports["gcs"]),"--dashboard-host=127.0.0.1","--dashboard-port="+str(ports["dashboard"])]
        else:args+=["--address="+head+":"+str(ports["gcs"])]
        sandbox(root,fs,cfg,args)
    elif action=="start":
        conf=root/"supervisord.conf"
        sock=root/"supervisor.sock"
        if sock.exists():
            supervisor(root,"status","ray");return
        if subprocess.run(["pgrep","-x","raylet"],stdout=subprocess.DEVNULL).returncode==0:
            raise RuntimeError("Foreign Ray process present")
        if subprocess.check_output(["nvidia-smi","--query-compute-apps=pid","--format=csv,noheader"],text=True).strip():
            raise RuntimeError("GPU has an existing compute process")
        conf.write_text(f"""[unix_http_server]
file={sock}
chmod=0600
[supervisord]
logfile={root}/supervisor.log
pidfile={root}/supervisor.pid
childlogdir={root}
[rpcinterface:supervisor]
supervisor.rpcinterface_factory=supervisor.rpcinterface:make_main_rpcinterface
[supervisorctl]
serverurl=unix://{sock}
[program:ray]
command=/usr/bin/python3 {root}/image_node.py ray {root}
autorestart=unexpected
startretries=3
startsecs=3
stopasgroup=true
killasgroup=true
stdout_logfile={root}/ray.log
redirect_stderr=true
""")
        checked("/usr/bin/python3","-m","supervisor.supervisord","-c",conf,env=dict(os.environ,PYTHONPATH=str(root/"site")))
    elif action in ("stop","uninstall"):
        if (root/"supervisor.sock").exists():supervisor(root,"shutdown")
        deadline=time.monotonic()+90
        while (root/"supervisor.sock").exists():
            if time.monotonic()>deadline:raise RuntimeError("Supervisor still owns the session")
            time.sleep(1)
        if action=="uninstall":
            if os.path.ismount(fs):
                fstype=subprocess.check_output(["findmnt","-n","-T",str(fs),"-o","FSTYPE"],text=True).strip()
                if "squashfuse" not in fstype:raise RuntimeError("Foreign mount in owned directory: "+fstype)
                checked("fusermount","-u",fs)
            if os.path.ismount(fs):raise RuntimeError("Uninstall left the runtime mounted")
            retired=root.with_name(root.name+".retired-"+str(time.time_ns()))
            root.rename(retired)
            # Preserve state, model responses and Ray logs; the head asset cache can recreate these files.
            for key in ("site","models","overlay","fuse","engine"):
                path=retired/key
                if path.is_dir() and not path.is_symlink():shutil.rmtree(path)
            for key in ("engine.sqfs","ray.token","management.token","instance.token"):
                (retired/key).unlink(missing_ok=True)
            print(json.dumps({"retired":str(retired),"root_exists":root.exists(),"mount_released":True}))
    else:raise ValueError("Unknown node action")


if __name__=="__main__": main()
