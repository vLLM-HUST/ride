"""Pinned workspace transport using the operator's strict SSH known-hosts configuration."""
import base64
import gzip
import hashlib
import json
import shlex
import subprocess
import sys
import time
from pathlib import Path

prior=Path(__file__).resolve().parent.parent/"runs/v01-four-9455"
sys.path.insert(0,str(prior))
import workspace_lifecycle as lifecycle

def ssh(command, data=None, limit=65):
    # Each short evidence read reuses an authenticated connection owned by this user.
    import os
    socket_dir=Path("/tmp")/("ride-evidence-ssh-"+str(os.getuid()))
    socket_dir.mkdir(mode=0o700,exist_ok=True)
    if socket_dir.is_symlink() or socket_dir.stat().st_uid!=os.getuid() or socket_dir.stat().st_mode & 0o077:
        raise RuntimeError("Unexpected SSH control directory")
    cmd=["ssh","-o","ControlMaster=auto","-o","ControlPersist=60","-S",str(socket_dir/"9455-tm2"),"-o","ProxyCommand=/usr/bin/nc -b en0 %h %p","-o","HostName=222.20.95.34","-p","50032",
         "-o","BatchMode=yes","-o","StrictHostKeyChecking=yes","-o","UpdateHostKeys=no","-o","ConnectTimeout=8",
         "-o","ServerAliveInterval=12","-o","ServerAliveCountMax=3","campus-50032",command]
    result=subprocess.run(cmd,input=data,capture_output=True,timeout=limit)
    if result.returncode:raise RuntimeError(f"workspace SSH exit {result.returncode}: {result.stderr.decode(errors='replace')[:220]}")
    return result.stdout

def api(path,data=None):
    target="http://10.72.0.169:8265"+path
    args=["curl","--noproxy","*","--max-time","40","-fsS"]
    if data is not None:
        payload=json.dumps(data)
        if len(payload)>110000:raise ValueError("Use staged submission for large Job payloads")
        args+=["-H","Content-Type: application/json","--data-binary",payload]
    command="set -o pipefail; "+shlex.join(args+[target])+" | gzip -1c"
    for attempt in range(3 if data is None else 1):
        try:return json.loads(gzip.decompress(ssh(command)))
        except (RuntimeError,subprocess.TimeoutExpired):
            if data is not None or attempt==2:raise
            time.sleep(1)

def submit(name,source):
    command=lifecycle.entrypoint(name,source)
    payload=json.dumps(dict(submission_id=name,entrypoint=command,entrypoint_num_cpus=0)).encode()
    if len(payload)<12000:return api("/api/jobs/",json.loads(payload))
    # Stage bounded chunks over SSH so a lost response cannot create another Job identity.
    # Temporary files belong to this transfer and contain executable source, never runtime credentials.
    remote=ssh("umask 077; mktemp -d /tmp/ride-framework.XXXXXXXX").decode().strip()
    import re
    if not re.fullmatch(r"/tmp/ride-framework\.[A-Za-z0-9]+",remote):raise ValueError("Invalid staging path")
    digest=hashlib.sha256(payload).hexdigest()
    try:
        for offset in range(0,len(payload),4096):
            chunk=payload[offset:offset+4096]
            code=f"import base64;open({remote+'/'+str(offset).zfill(8)!r},'wb').write(base64.b64decode({base64.b64encode(chunk).decode()!r}))"
            for attempt in range(3):
                try:ssh(shlex.join(["python3","-c",code]));break
                except (RuntimeError,subprocess.TimeoutExpired):
                    if attempt==2:raise
        code=f"""import json,requests,pathlib,hashlib
p=pathlib.Path({remote!r})
raw=b''.join(f.read_bytes() for f in sorted(p.iterdir()))
assert hashlib.sha256(raw).hexdigest()=={digest!r}
s=requests.Session();s.trust_env=False
root='http://10.72.0.169:8265/api/jobs/'
data=json.loads(raw); prior=s.get(root+data['submission_id'],timeout=8)
if prior.status_code==404:
 r=s.post(root,json=data,timeout=35);r.raise_for_status()
else:
 prior.raise_for_status();assert prior.json()['entrypoint']==data['entrypoint']
print(json.dumps({{'submission_id':data['submission_id']}}))
"""
        return json.loads(ssh(shlex.join(["python3","-c",code])))
    finally:
        try:ssh(shlex.join(["python3","-c",f"import shutil;shutil.rmtree({remote!r})"]))
        except (RuntimeError,subprocess.TimeoutExpired):pass
lifecycle.api=api
deployment,SESSION,ROOT=lifecycle.deployment,lifecycle.SESSION,lifecycle.ROOT
