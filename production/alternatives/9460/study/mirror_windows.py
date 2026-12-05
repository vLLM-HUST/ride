"""Copy complete 9460 result files during long trials; never delete or mutate remote evidence."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from operate import DEPLOY, K, call

FILES={"run.json","requests.jsonl","before.json","after.json","resources.jsonl","npu-attestation.json","replica-access.json"}
GROUPS={"primary","calibration-stock-proxy-0","calibration-stock-proxy-1","stock-proxy-0","stock-proxy-1"}
WINDOW=re.compile(r"(?:cal-[0-8]|r[0-2]-n[124]-m[0-8]-(?:ray-default|ride-off|ride-noop|ride-request))")
REMOTE="""
import base64,hashlib,json,re,sys
from pathlib import Path
base,candidate,run,runtime=sys.argv[1:5]
base=Path(base); home=base/'p6-candidates'/candidate
assert re.fullmatch('[0-9a-f]{64}',candidate) and json.loads((base/'active.json').read_bytes())['run']==run
assert (home/run/'handoff.json').is_file() and json.loads((home/run/'handoff.json').read_bytes())==dict(run=run,runtime=runtime,variant=candidate)
if sys.argv[5]=='index':
    result=[]
    for g in sorted(GROUPS):
        root=home/'p6-study'/run/'study' if g=='primary' else home/run/'stock-controls'/g/'study'
        for p in root.glob('*'):
            if WINDOW.fullmatch(p.name) and (p/'run.json').is_file() and (p/'after.json').is_file():
                present=sorted(n for n in FILES if (p/n).is_file())
                result.append((g,p.name,present))
    print(json.dumps(result))
else:
    g,key=sys.argv[5:7]; assert g in GROUPS and WINDOW.fullmatch(key)
    root=home/'p6-study'/run/'study' if g=='primary' else home/run/'stock-controls'/g/'study'
    folder=root/key
    assert (folder/'run.json').is_file() and (folder/'after.json').is_file()
    rows={}
    for n in sys.argv[7:]:
        assert n in FILES
        p=folder/n
        assert p.resolve()==p and p.is_file() and p.stat().st_size<=300000000
        before=p.stat()
        data=p.read_bytes()
        assert len(data)==before.st_size and p.stat().st_mtime_ns==before.st_mtime_ns
        rows[n]=[hashlib.sha256(data).hexdigest(),base64.b64encode(data).decode()]
    print(json.dumps(rows))
"""


def read_remote(head,candidate,run,runtime,args):
    script="import re\nGROUPS="+repr(GROUPS)+"\nFILES="+repr(FILES)+"\nWINDOW=re.compile("+repr(WINDOW.pattern)+")\n"+REMOTE
    raw=call([*K,"exec","-i",head,"-c","ray-head","--","python3","-",DEPLOY,candidate,run,runtime,*args],
             input=script.encode(),capture_output=True)
    return json.loads(raw.stdout)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("receipts",type=Path)
    p.add_argument("--interval-seconds",type=int,default=120)
    p.add_argument("--once",action="store_true")
    args=p.parse_args()
    if args.interval_seconds < 60:
        raise ValueError("poll at most once a minute")
    here=args.receipts.resolve()
    generation=json.loads((here/"runtime.json").read_bytes())
    candidate=json.loads((here/"bootstrap-submit.json").read_bytes())["variant"]
    local=here/"window-originals"
    local.mkdir(mode=0o700,exist_ok=True)
    journal=local/"transfers.jsonl"
    completed=set()
    if journal.is_file():
        for line in journal.read_text().splitlines():
            row=json.loads(line)
            data=(local/row["group"]/row["key"]/row["file"]).read_bytes()
            if hashlib.sha256(data).hexdigest()!=row["sha256"]:raise ValueError("changed prior local evidence")
            completed.add((row["group"],row["key"],row["file"]))
    while True:
        try:
            raw=call([*K,"get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"],capture_output=True)
            pod,=json.loads(raw.stdout)["items"]
            if pod["metadata"]["ownerReferences"][0]["uid"]!="d78af184-4292-470a-91a7-1b631a1de800":
                raise ValueError("unrelated workspace")
            head=pod["metadata"]["name"]
            def read(*args):
                return read_remote(head,candidate,generation["private_run"],generation["runtime"],list(args))
            for group,key,available in read("index"):
                if group not in GROUPS or not WINDOW.fullmatch(key) or not set(available)<=FILES:raise ValueError("unrecognized result")
                names=[n for n in available if (group,key,n) not in completed]
                if not names:continue
                rows=read(group,key,*names)
                if set(rows)!=set(names):raise ValueError("missing requested original")
                target=local/group/key
                target.mkdir(mode=0o700,parents=True,exist_ok=True)
                for name,(digest,encoded) in rows.items():
                    data=base64.b64decode(encoded,validate=True)
                    if hashlib.sha256(data).hexdigest()!=digest:raise ValueError("export hash mismatch")
                    dest=target/name
                    if dest.exists():
                        if dest.is_symlink() or dest.read_bytes()!=data:raise ValueError("changed local original")
                    else:
                        with dest.open("xb") as f:f.write(data)
                    with journal.open("a") as out:
                        out.write(json.dumps(dict(epoch=time.time(),group=group,key=key,file=name,bytes=len(data),sha256=digest))+"\n")
                    completed.add((group,key,name))
        except (subprocess.CalledProcessError,json.JSONDecodeError) as exc:
            print(json.dumps(dict(epoch=time.time(),error="workspace connection failed",code=getattr(exc,"returncode",None))),file=sys.stderr,flush=True)
            if args.once:raise
        if args.once:return
        time.sleep(args.interval_seconds)


if __name__=="__main__":
    os.umask(0o077)
    main()
