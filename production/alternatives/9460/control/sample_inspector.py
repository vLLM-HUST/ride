"""Observe a sealed mixed run without sending model traffic or management writes."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time
from operate import KUBE,invoke


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-path",required=True,type=Path)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--seal",required=True)
    p.add_argument("inspect_args",nargs=argparse.REMAINDER)
    args=p.parse_args()
    if args.inspect_args[0]!="--":raise ValueError("Pass the inspector options after --")
    head,=[pod["metadata"]["name"] for pod in json.loads(invoke(KUBE+["get","pods","-l",
        "ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)["items"]
        if pod["status"]["phase"]=="Running"]
    script="""import hashlib,json,pathlib,sys
root=pathlib.Path(sys.argv[1]);plan=(root/'mixed-plan.json').read_bytes()
if hashlib.sha256(plan).hexdigest()!=sys.argv[2]:raise ValueError('wrong mixed run')
print(json.dumps([json.loads(plan)['hooks'],json.loads((root/'mixed-run/traffic/run.json').read_bytes())['started_unix']]))
"""
    hooks,start=json.loads(invoke(KUBE+["exec",head,"-c","ray-head","--","python","-c",script,str(args.run_path),args.seal]).stdout)
    with args.output.open("x",buffering=1) as f:
        for delay,label in [(0,"initial")]+[(delay+10,name) for delay,name in hooks]+[(3650,"end_of_traffic")]:
            while time.time()<start+delay:
                time.sleep(min(30,start+delay-time.time()))
            result=subprocess.run([sys.executable,str(Path(__file__).with_name("observe_runtime.py")),*args.inspect_args[1:]],capture_output=True)
            observed=time.time()-start
            row=dict(planned_offset=delay,actual_offset=observed,phase=label,exit=result.returncode)
            if result.returncode==0:row["snapshot"]=json.loads(result.stdout)
            print(json.dumps(row),file=f)
if __name__=="__main__":main()
