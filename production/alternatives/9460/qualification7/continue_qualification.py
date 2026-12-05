"""Finish .7 after its independent 144-request operator explicitly returns the exclusive window."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

HERE=Path(__file__).resolve().parent
AREA=HERE.parent
RIDE=AREA.parents[2]
LOCK=RIDE/"production/wheels/9460-request-metrics7.json"


def read(path):
    return json.loads(path.read_bytes())


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--post-run-attempt",choices=["initial","reconnect"],default="initial");p.add_argument("evidence",type=Path);p.add_argument("--trace-handoff-file",type=Path,required=True)
    p.add_argument("--accepted-sha256",required=True);a=p.parse_args();folder=a.evidence.resolve()
    if hashlib.sha256(a.trace_handoff_file.read_bytes()).hexdigest()!=a.accepted_sha256:
        raise ValueError("controlled trace handoff moved")
    manager=read(folder/"manager2.json");start=read(folder/"model-start.json");model=read(folder/"model-ready.json")
    binding=read(folder/"binding.json")["result"];gen=binding["private_run"];scope=binding["run"]
    lock=read(LOCK);job=start["job_id"];capsule=read(folder/"capsule.json")
    trace=read(a.trace_handoff_file)
    if not (trace["model_job"]==job==model["job"] and trace["application"]==model["application"] and
            trace["runtime"]==manager["runtime"] and trace["window_returned"] is True and trace["submitted"]==144):
        raise ValueError("handoff for a different model or incomplete window")
    args=["--expected-run",gen,"--expected-runtime",manager["runtime"],"--expected-model-job",job,
          "--require-request-metrics","--require-geometry","--require-engine-sampler","--request-wheel-sha256",lock["sha256"]]
    def call(label,script,argv,required=True):
        marker=folder/(label+".exit");out=folder/(label+".json")
        if marker.is_file():
            code=int(marker.read_text())
        else:
            # A killed local caller can safely re-attach to the same Ray Job action ID.
            if out.exists():out.rename(folder/(label+".interrupted-"+str(out.stat().st_mtime_ns)+".json"))
            with out.open("xb") as stdout,(folder/(label+".stderr")).open("ab") as stderr:
                cmd=[sys.executable,str(script),*map(str,argv)];result=subprocess.run(cmd,stdout=stdout,stderr=stderr)
            code=result.returncode;marker.write_text(str(code))
            with (folder/"qualification-commands.jsonl").open("a") as log:print(json.dumps(dict(argv=cmd,exit=code)),file=log)
        if required and code:raise RuntimeError(label+" failed; receipts at "+str(folder))
        return code
    def mixed(name,extra=(),required=True):
        return call(name,AREA/"study/operate_mixed.py",[name,*args,"--operation","metrics7-"+name,*extra],required)
    def export(name):
        return call("export-"+name,AREA/"control/export_mixed.py",["--run",gen,"--study",scope,"--model-job",job,folder/name])
    mixed("trace7-fault",required=False)
    mixed("trace7-remove");export("trace7-evidence")
    call("independent-interruption",HERE/"verify_interruption.py",[folder/"trace7-evidence"],False)
    mixed("calibrate");mixed("setup");mixed("freeze");seal=read(folder/"freeze.json")["result"]["seal"]
    option=["--manifest-sha256",seal]
    mixed("run",option,False)
    # An SSH exit code describes the local transport. The original Ray Job may still hold the qualification lock.
    call("formal-terminal", HERE/"observe_job.py", [folder])
    suffix="" if a.post_run_attempt=="initial" else "-reconnect"
    call("audit",AREA/"study/operate_mixed.py",["audit",*args,"--operation","metrics7-audit"+suffix,*option],False)
    export("completed-workload")
    call("independent-workload",AREA/"study/inspect_mixed.py",[folder/"completed-workload",*option],False)
    for name,data in (("operate_dual-start.json",start),("request-candidate.json",lock)):
        dest=folder/name
        if not dest.exists():dest.write_text(json.dumps(data))
        elif read(dest)!=data:raise ValueError("qualification identity collision")
    call("finish",AREA/"control/finish_qualification.py",["--generation",gen,"--runtime",manager["runtime"],
        "--revision","metrics7","--model-7b","/workspace/home/ride-production-260/models/Qwen2.5-7B-Instruct",
        "--operation-suffix="+suffix,"--capsule",capsule["capsule"],"--candidate-lock",LOCK,"--out",folder])


if __name__=="__main__":main()
