"""Head-side coordinator for locked OCI native engines; Ansible owns SSH fanout."""
import fcntl
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import tempfile
import time

from baremetal import HERE, check_profiles, inventory, read, require, write


def main(action,c,path,known_hosts,assets,model_asset,extra):
    nodes=inventory(c)
    root=Path(c["root"])
    os.umask(0o077)
    state=Path.home()/".local/state/ride-images"/c["id"]
    state.mkdir(parents=True,exist_ok=True)
    mutex=(state/"operation.lock").open("a")
    fcntl.flock(mutex,fcntl.LOCK_EX|fcntl.LOCK_NB)
    run=Path(tempfile.mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-"),dir=state))
    print("Operation evidence",run,flush=True)
    remote_opts=["-oBatchMode=yes","-oStrictHostKeyChecking=yes","-oUserKnownHostsFile="+str(known_hosts)]
    ansible_env=dict(os.environ,ANSIBLE_HOST_KEY_CHECKING="True",ANSIBLE_NOCOLOR="1",
                     ANSIBLE_SSH_ARGS=shlex.join(remote_opts),ANSIBLE_LOCAL_TEMP=str(run/"ansible-tmp"))
    def call(argv,**kw):
        with (run/"commands.jsonl").open("a") as log:print(json.dumps(list(map(str,argv))),file=log)
        return subprocess.run(list(map(str,argv)),check=True,**kw)
    baseline=state/"binding.json"
    binding={"head":nodes[0],"ports":c["ports"],"root":str(root),"image":c["image"]}
    if baseline.exists():require(read(baseline)==binding,"Installation differs from recorded owner")
    if action in ("discover","plan","apply","deploy","prepare","provision","add-node","upgrade","rollback"):
        profiles=[]
        for node in nodes:
            result=call(["ssh",*remote_opts,"-oConnectTimeout=8",node["ssh"],"python3 -"],input=(HERE/"probe.py").read_bytes(),stdout=subprocess.PIPE)
            p=json.loads(result.stdout)
            write(run/(node["ip"]+".json"),p);profiles.append(p)
        check_profiles(c,profiles)
        if action in ("discover","plan"):return
    if not baseline.exists():
        require(action in ("apply","deploy","prepare"),"No recorded installation")
        write(baseline,binding)
    for secret in ("ray.token","instance.token","management.token","owner-id"):
        dest=state/secret
        if not dest.exists():dest.write_text(secrets.token_hex(32))
    owner=(state/"owner-id").read_text()
    write(state/"cluster.json",c)
    hosts={f'n{i}':dict(ansible_host=n["ssh"],ansible_python_interpreter="/usr/bin/python3",placement=n) for i,n in enumerate(nodes)}
    variables=dict(root=str(root),owner_id=owner,operator_state=str(state),assets=str(assets),
                   model_asset=model_asset,model_revision=c["model"]["revision"],rsync_ssh=shlex.join(["ssh",*remote_opts]))
    inv=run/"hosts.json";write(inv,{"all":{"hosts":hosts,"vars":variables}})
    membership=state/"members.json"
    if membership.exists():require(all(n in nodes for n in read(membership)),"Cannot drop owned hosts during apply")
    def owned(node):
        result=call(["ssh",*remote_opts,node["ssh"],"cat "+shlex.quote(str(root/"owned-by"))],capture_output=True,text=True)
        require(result.stdout==owner,"Node ownership mismatch")
    def remote(n,verb):
        owned(n)
        return call(["ssh",*remote_opts,n["ssh"],shlex.join(["/usr/bin/python3",str(root/"image_node.py"),verb,str(root)])])
    def app(verb,*args):
        owned(nodes[0])
        cmd=["/usr/bin/python3",str(root/"image_node.py"),"exec",str(root),"python3",str(root/"image_app.py"),verb,str(root),*args]
        with (run/(verb+".log")).open("a") as log:
            try:call(cmd,stdout=log,stderr=subprocess.STDOUT)
            finally:
                with open(log.name) as inp:print(inp.read()[-4000:],flush=True)
    if action in ("prepare","apply","deploy","add-node","upgrade","rollback"):
        from bootstrap_assets import prepare
        from operator_env import executable
        ansible=executable(assets,state)
        prepare(c,assets,model_asset)
        with (run/"prepare.log").open("w") as log:
            call([ansible,"-i",inv,HERE/"image-prepare.yml"],env=ansible_env,stdout=log,stderr=subprocess.STDOUT)
        if action=="prepare":return
    if action in ("apply","deploy","add-node","provision","upgrade","rollback"):
        for n in nodes:
            remote(n,"start")
            if n["role"]=="head":
                import socket
                deadline=time.monotonic()+120
                while True:
                    try:
                        with socket.create_connection((n["ip"],c["ports"]["gcs"]),timeout=2):break
                    except OSError:
                        if time.monotonic()>deadline:raise
                        time.sleep(1)
        app("nodes");write(membership,nodes)
        if action=="provision":return
        app(action if action in ("upgrade","rollback") else "deploy");app("verify")
    elif action=="uninstall":
        app("retire")
        for n in reversed(nodes):remote(n,"uninstall")
        membership.unlink(missing_ok=True)
    elif action=="fault-worker":
        worker=nodes[-1]
        require(worker["role"]=="worker","Only an owned worker may be interrupted")
        app("status")
        remote(worker,"stop")
        try:
            time.sleep(10)
        finally:remote(worker,"start")
        app("nodes");app("scale",str(c["model"]["replicas"]));app("status");app("verify")
    elif action in ("status","verify","logs","scale","fault-replica"):app(action,*extra)
    else:raise ValueError(action)
    print("Completed operation",action,"evidence",run)
