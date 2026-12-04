"""Estimate originals from measured calibration bytes and observe the private study's actual filesystems."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import subprocess
from pathlib import Path
import time

from operate import DEPLOY, K, REPO, call

PRIVATE_CLUSTER = "d78af184-4292-470a-91a7-1b631a1de800"
FORMAL = json.loads((REPO / "production/serving/protocol.json").read_bytes())["formal"]
WINDOW_FILES = ("requests.jsonl", "replica-access.json", "resources.jsonl", "run.json",
                "before.json", "after.json", "npu-attestation.json")


def estimate(samples):
    fixed, per_request = [], []
    for directory in samples:
        sizes = {name:(directory/name).stat().st_size for name in WINDOW_FILES}
        count = len((directory/"requests.jsonl").read_bytes().splitlines())
        variable = sizes["requests.jsonl"] + sizes["replica-access.json"]
        fixed.append(sum(sizes.values()) - variable)
        per_request.append(variable/count)
    # 4 instrumented arms plus two separately measured stock routing configurations.
    copies = len(FORMAL["seeds"]) * len(FORMAL["replicas"]) * (len(FORMAL["arms"])+2)
    windows = copies*len(FORMAL["rate_grid_multipliers"])
    cases=[]
    for base in (0.5,1,2,4,8,16,32,64):
        count=copies*sum(math.ceil(FORMAL["arrival_seconds"]*base*m) for m in FORMAL["rate_grid_multipliers"])
        cases.append(dict(base_rate=base,windows=windows,arrivals=count,
                          predicted_window_files_bytes=math.ceil(windows*max(fixed)+count*max(per_request))))
    return dict(samples=[str(d.relative_to(REPO)) for d in samples],max_fixed_bytes=max(fixed),
                max_variable_bytes_per_request=max(per_request),cases=cases,
                exclusions=["Ray/Serve logs","worker temp files","model compile cache","additional Mod diagnostics",
                            "orchestration and archive copies"])


def storage(run):
    pods=json.loads(call([*K,"get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"],
                         capture_output=True).stdout)["items"]
    if len(pods)!=4 or any(p["metadata"]["ownerReferences"][0]["uid"]!=PRIVATE_CLUSTER for p in pods):
        raise ValueError("different workspace allocation")
    script="""
import json,os,sys
from pathlib import Path
base=Path(sys.argv[1]);active=json.loads((base/'active.json').read_bytes())
if active['run']!=sys.argv[2]:raise ValueError('different private generation')
out={}
for key,path in [('ray_log_fs','/tmp'),('study_fs',str(base))]:
    s=os.statvfs(path)
    out[key]={'available':s.f_frsize*s.f_bavail,'total':s.f_frsize*s.f_blocks,'path':path}
print(json.dumps(out))
"""
    def sample(p):
        name=p["metadata"]["name"]
        data=call([*K,"exec",name,"-c","ray-"+p["metadata"]["labels"]["ray.io/node-type"],"--","python3","-c",
                   script,DEPLOY,run],capture_output=True)
        return dict(pod=name,node=p["spec"]["nodeName"],**json.loads(data.stdout))
    with ThreadPoolExecutor(max_workers=4) as pool:
        return list(pool.map(sample,pods))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("destination",type=Path)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--interval-seconds",type=int)
    args=p.parse_args()
    if args.interval_seconds is not None and args.interval_seconds<60:
        raise ValueError("sample at most once a minute")
    earlier=REPO/"production/alternatives/9460/recovery/generation3/metrics6-qualification"
    samples=[earlier/"instrumented-lowest",*sorted(earlier.glob("stock-controls/calibration-stock-*/study/cal-0"))]
    if len(samples)!=3:raise ValueError("missing original native reference calibration")
    forecast=estimate(samples)
    args.destination.parent.mkdir(exist_ok=True,parents=True)
    with args.destination.open("a",buffering=1) as stream:
        while True:
            row=dict(utc=time.time(),generation=args.expected_run)
            try:
                row["mounts"]=storage(args.expected_run)
                row["forecast"]=forecast
            except (OSError, ValueError, subprocess.CalledProcessError) as exc:
                row["error"]=type(exc).__name__
            stream.write(json.dumps(row,sort_keys=True)+"\n")
            if args.interval_seconds is None:return
            time.sleep(args.interval_seconds)


if __name__=="__main__":
    os.umask(0o077)
    main()
