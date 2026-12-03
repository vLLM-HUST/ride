"""Monitor exact predeclared Jobs, validate calibration, then freeze and collect all arms."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import time

from jobs import api,folder as d

def command(script,*args,output=None):
    result=subprocess.run([sys.executable,str(d/script),*map(str,args)],check=True,stdout=subprocess.PIPE,text=True)
    if output:output.write_text(result.stdout)
    return result.stdout

def collect(run):
    name="ride-v01-"+run
    while True:
        row=api("/api/jobs/"+name)
        if row["status"] in ("SUCCEEDED","FAILED","STOPPED"):break
        time.sleep(12)
    command("jobs.py","status",name)
    command("jobs.py","logs",name)
    command("collect.py",run,output=d/(run+"-retrieval.txt"))
    if row["status"]!="SUCCEEDED":raise RuntimeError(name+" "+row["status"])

def formal(host):
    name="mb0-formal-"+host
    command("jobs.py","submit","ride-v01-"+name,d/(name+".py"))
    collect(name)

if __name__=="__main__":
    collect("mb0-capacity02")
    base=d/"mb0-capacity02/ray-default/capacity"
    result=json.loads((base/"run.json").read_text())
    requests=[json.loads(s) for s in (base/"requests.jsonl").read_text().splitlines()]
    if not (len(requests)==result["completed"]==24 and all(r["usage"]["prompt_tokens"]==512 and r["usage"]["completion_tokens"]==128 for r in requests)):
        raise ValueError("calibration incomplete or token shape differs")
    (d/"mb0-capacity-final.json").write_text(json.dumps(result,indent=2))
    command("freeze_mb0.py")
    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(formal,("tm1","tm2","tm4")))
