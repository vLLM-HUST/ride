"""Operate only the verified native smoke Job in a reconstructed four-node private generation."""
import argparse
import json
from pathlib import Path
from rebuild import BASE,within


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("submit","status","check","remove"))
    p.add_argument("--live",type=Path,required=True)
    p.add_argument("--expected-run",required=True)
    a=p.parse_args()
    live=json.loads(a.live.read_bytes())
    run=live["release"]
    if run["run"]!=a.expected_run or len(live["physical"])!=4:raise ValueError("unbound private generation")
    head,=[n["pod"] if "pod" in n else n["hostname"] for n in live["physical"] if n["ip"]==run["head"]]
    # A much later generation can legitimately reuse exactly this GCS address; always check the release ID.
    guard="""import fcntl,json,os,subprocess,sys
from pathlib import Path
base=Path(sys.argv[1]);expected=sys.argv[2]
with (base/'operator.lock').open('r+') as lock:
    fcntl.flock(lock,fcntl.LOCK_SH|fcntl.LOCK_NB)
    release=json.loads((base/'active.json').read_bytes())
    if release['run']!=expected:raise ValueError('private generation changed')
    subprocess.run([sys.executable,str(base/'serving/protected_run.py'),*sys.argv[3:]],check=True)
"""
    entry=["verify.py"] if a.action=="check" else ["job.py",a.action]
    within(head,[BASE+"/venv/bin/python","-c",guard,BASE,a.expected_run,*entry,"--gcs",run["gcs"]])
