"""Start an idle management Runtime from the release's verified .6 payload after handoff."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"release"))
from lifecycle import CONTROL,artifacts,keep,materialize,model_flags,read,require,vacancy


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--release",required=True)
    parser.add_argument("--state",type=Path,required=True)
    a=parser.parse_args()
    require(re.fullmatch("ride-9460-private-[0-9a-f]{12}",a.expected_run) and re.fullmatch("graph[a-z0-9-]{1,30}",a.release),
            "expected private run and a study-specific release label")
    folder=a.state.resolve()
    if not folder.exists():folder.mkdir(parents=True,mode=0o700)
    require(not a.state.is_symlink() and folder.stat().st_uid==os.getuid() and folder.stat().st_mode&0o077==0,
            "a private qualification receipt directory is required")
    digest,versions=artifacts("v6")
    keep(folder/"runtime-intent.json",dict(generation=a.expected_run,release=a.release,version_set=digest))
    if not (folder/"vacancy.json").exists():keep(folder/"vacancy.json",vacancy(a.expected_run))
    with tempfile.TemporaryDirectory() as temp:
        source=versions["candidate"]
        release=Path(temp)
        materialize(source,release)
        control=release/CONTROL
        def invoke(file,*args):
            raw=subprocess.check_output([sys.executable,str(control/file),*args])
            return json.loads(raw)
        if not (folder/"overlay.json").exists():
            keep(folder/"overlay.json",invoke("stage_request_metrics.py","--candidate-lock",str(release/source["request_descriptor"])))
        if not (folder/"manager.json").exists():
            manager=invoke("operate.py","start","--expected-run",a.expected_run,"--release",a.release)
            keep(folder/"manager.json",manager)
        manager=read(folder/"manager.json")
        runtime=manager["runtime"];management_job=manager["management_job"]
        require(manager["private_generation"]==a.expected_run,"different private generation")
        if not (folder/"observer-retired.json").exists():
            retired=invoke("operate_dual.py","retire-observer","--expected-observer",manager["observer_job"],
                           "--expected-generation",a.expected_run,"--expected-runtime",runtime,*model_flags(source,"defaults"))
            keep(folder/"observer-retired.json",retired)
        end=time.monotonic()+120
        while True:
            row=invoke("operate.py","status","--expected-run",a.expected_run,"--expected-management-job",management_job)
            controllers=row["registered"]["controllers"]
            require(len(controllers)==1 and controllers[0]["job_id"]==manager["observer_job"],"foreign controller")
            if controllers[0]["job_status"]=="STOPPED":break
            require(time.monotonic()<end,"system observer did not stop");time.sleep(1)
        require(not row["registered"]["model_services"] and not row["applications"],"another model owns the candidate")
        if not (folder/"ready.json").exists():keep(folder/"ready.json",row)
        print(json.dumps(dict(runtime=runtime,management_job=management_job,private_run=a.expected_run,
                              observer=controllers[0]["job_status"],state=str(folder))))


if __name__=="__main__":
    os.umask(0o077)
    main()
