"""Run real team-client requests for a specific released service through a private Coder forward."""
import argparse
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.request
import urllib.parse
import uuid

from lifecycle import HERE,artifacts,read,require


def endpoint(live,port):
    target=urllib.parse.urlsplit(live["endpoint"])
    require(target.scheme=="http" and target.hostname=="127.0.0.1" and target.port==18671 and
            not target.query and not target.fragment and target.path.startswith("/ride-v01-9460-dual") and
            live["application"].startswith(target.path[1:]+"-") and ".." not in target.path and
            set(live["models"])=={"qwen-0.5b","qwen-7b"},"invalid published service target")
    return f"http://127.0.0.1:{port}{target.path}/v1"


def main():
    c=argparse.ArgumentParser(description=__doc__)
    c.add_argument("--state",type=Path,required=True)
    c.add_argument("--expected-run",required=True);c.add_argument("--campaign",required=True)
    c.add_argument("--coder-config",type=Path,default=Path.home()/".config/coder-9460")
    c.add_argument("--artifact-set",choices=("v6","v7"),default="v6")
    args=c.parse_args()
    owner=read(args.state/"owner.json")
    require(owner["run"]==args.expected_run and owner["campaign"]==args.campaign and
            owner["lock"]==artifacts(args.artifact_set)[0] and not (args.state/"service.remove-model.json").exists(),
            "service campaign or artifact differs, or removal already started")
    live=read(args.state/"service.live.json")["result"]
    require(live["job"]==read(args.state/"service.deploy.json")["result"]["job_id"],"unexpected active service Job")
    directory=args.state/("client-"+uuid.uuid4().hex)
    directory.mkdir(mode=0o700)
    with socket.socket() as candidate:
        candidate.bind(("127.0.0.1",0))
        port=candidate.getsockname()[1]
    base=endpoint(live,port)
    cmd=["coder","--global-config",str(args.coder_config),"port-forward","admin/myc-ride-prod-260",
         "--tcp",f"127.0.0.1:{port}:18671"]
    http=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with (directory/"tunnel.log").open("w") as log:
        proc=subprocess.Popen(cmd,stdout=log,stderr=log)
        try:
            until=time.monotonic()+60
            while proc.poll() is None and time.monotonic()<until:
                try:
                    with http.open(base+"/models",timeout=3) as res:
                        models=json.load(res)
                    if {m["id"] for m in models["data"]}==set(live["models"]):break
                except (OSError,ValueError):
                    pass
                time.sleep(.5)
            else:
                raise RuntimeError("Coder forward failed to reach the expected catalog; see "+str(directory/"tunnel.log"))
            result={}
            for model in sorted(live["models"]):
                out=directory/(model+".json")
                require(proc.poll() is None,"owned Coder tunnel exited")
                subprocess.run([sys.executable,str(HERE.parent/"client_probe.py"),str(out),"--base",base,"--model",model],check=True,stdout=subprocess.DEVNULL)
                row=read(out);item=row["response"]
                result[model]=dict(client_id=row["request_id"],completion_id=item["id"],usage=item["usage"])
            require(proc.poll() is None,"Coder tunnel changed during requests")
            manifest=dict(run=owner["run"],campaign=owner["campaign"],wheel_lock=owner["lock"],model_job=live["job"],
                          application=live["application"],workspace="admin/myc-ride-prod-260",responses=result)
            with (directory/"receipt.json").open("x") as file:json.dump(manifest,file,indent=2)
            print(json.dumps(dict(**manifest,path=str(directory)),indent=2))
        finally:
            proc.terminate()
            try:proc.wait(timeout=10)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()


if __name__=="__main__":
    main()
