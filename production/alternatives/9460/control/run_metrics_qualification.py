"""Run a newly bound, instrumented dual release after the preceding models are retired."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

from operate import BASE, KUBE, ROOT, invoke


def capture(output, program, args, *, required=True):
    """Persist each phase and its exit code, including unsuccessful formal runs."""
    stdout=output/(program+"-"+args[0]+".json")
    stderr=stdout.with_suffix(".stderr")
    command=[sys.executable,str((ROOT if program=="operate_dual" else ROOT.parent/"study")/(program+".py")),*args]
    if stdout.exists() or stderr.exists():
        raise ValueError("Evidence path already used: "+str(stdout))
    with stdout.open("xb") as out,stderr.open("xb") as err:
        result=subprocess.run(command,stdout=out,stderr=err)
    receipt=dict(command=command,exit_code=result.returncode)
    with (output/"operations.jsonl").open("a") as events:
        events.write(json.dumps(receipt)+"\n")
    if result.returncode:
        if required:raise RuntimeError("Review "+str(stderr))
        return {}
    return json.loads(stdout.read_bytes())


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("generation","runtime","revision","model-7b","out"):
        parser.add_argument("--"+name,required=True)
    parser.add_argument("--targeted-precheck",action="store_true",help="run only the separately scoped Request correctness precheck")
    parser.add_argument("--handoff-precheck",action="store_true",help="use separate controller IDs to qualify replica handoff before formal setup")
    parser.add_argument("--candidate-lock",type=Path)
    parser.add_argument("--engine-sampler",action="store_true")
    parser.add_argument("--engine-geometry",action="store_true")
    args=parser.parse_args()
    output=Path(args.out)
    output.mkdir(parents=True,mode=0o700,exist_ok=False)
    dual=["--expected-runtime",args.runtime,"--expected-generation",args.generation,
          "--model-7b",args.model_7b,"--profile","three-mod","--binding-revision",args.revision,"--request-metrics"]
    geometry=["--engine-geometry"] if args.engine_geometry else []
    if args.engine_sampler:geometry.append("--engine-sampler")
    wheel_flags=[]
    if args.candidate_lock:
        from candidate import load
        lock,_=load(args.candidate_lock)
        if not args.engine_sampler:raise ValueError("Candidate lock requires the registry sampler")
        wheel_flags=["--request-wheel-sha256",lock["sha256"]]
        (output/"request-candidate.json").write_bytes(args.candidate_lock.read_bytes())
    geometry+=wheel_flags
    dual+=geometry
    started=capture(output,"operate_dual",["start",*dual])
    job,service=started["job_id"],started["id"]
    pods=json.loads(invoke([*KUBE,"get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    head,=[p["metadata"]["name"] for p in pods["items"] if not p["metadata"].get("deletionTimestamp") and p["status"]["phase"]=="Running"]
    timeline=invoke([*KUBE,"exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-",job,args.generation,service],
                    (ROOT/"watch_model.py").read_bytes())
    (output/"model-timeline.jsonl").write_bytes(timeline.stdout)
    capture(output,"operate_dual",["status",*dual])
    # The exporter flush interval is independent of OpenAI readiness. Wait on actual
    # data from the same replica before paying for calibration or admitting traffic.
    deadline=time.monotonic()+120
    with (output/"native-request-telemetry.jsonl").open("x") as samples:
        while True:
            response=invoke([*KUBE,"exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-",
                             "--expected-run",args.generation,"--service",service,"--model-job",job,*geometry],
                            (ROOT/"read_request_metrics.py").read_bytes())
            row=json.loads(response.stdout.decode().splitlines()[-1])
            samples.write(json.dumps(row)+"\n");samples.flush()
            if args.candidate_lock and row["source_sha256"]!=lock["source_sha256"]["ray_metrics.py"]:
                raise ValueError("Remote telemetry source differs from the frozen package")
            if row["healthy"]:break
            if time.monotonic()>=deadline:raise ValueError("Missing engine telemetry before calibration")
            time.sleep(4)
    common=["--expected-run",args.generation,"--expected-runtime",args.runtime,"--expected-model-job",job,"--require-request-metrics"]
    common+=wheel_flags
    if args.engine_sampler:common.append("--require-engine-sampler")
    if args.engine_geometry:common.append("--require-geometry")
    def phase(action,flags=(),required=True):
        return capture(output,"operate_mixed",[action,*common,"--operation",args.revision+"-"+action,*flags],required=required)
    checked=phase("check")
    def retire_after_gate(study, evidence):
        subprocess.run([sys.executable,str(ROOT/"export_mixed.py"),"--run",args.generation,"--study",study,
                        "--model-job",job,str(evidence)],check=True)
        capture(output,"operate_dual",["stop",*dual])
        target=evidence/"mixed-target.json"
        if not target.is_file():target=evidence/"handoff/mixed-target.json"
        with (output/"released-drivers.json").open("xb") as out:
            subprocess.run([sys.executable,str(ROOT/"read_devices.py"),"--expected-run",args.generation,
                            "--target",str(target),"--require-idle"],check=True,stdout=out)
    if args.targeted_precheck:
        if not args.candidate_lock:raise ValueError("Explicit candidate lock required for correctness-only qualification")
        result=phase("precheck",required=False)
        phase("remove")
        study=checked["result"]["run"]
        retire_after_gate(study,output/"precheck-evidence")
        print(json.dumps(dict(study=study,model_job=job,service=service,precheck_job_succeeded=bool(result),formal="NOT RUN")))
        return
    if args.handoff_precheck:
        if not args.candidate_lock or not args.engine_sampler:
            raise ValueError("Replica handoff requires an exact engine-sampler candidate lock")
        if not phase("handoff",required=False):
            retire_after_gate(checked["result"]["run"],output/"handoff-failed")
            raise RuntimeError("Replica handoff qualification failed; diagnostic evidence retained and formal workload not started")
    phase("calibrate")
    phase("setup")
    frozen=phase("freeze")
    seal=frozen["result"]["seal"]
    if checked["result"]["run"]!=frozen["result"]["run"]:raise ValueError("Study changed before freeze")
    phase("run",["--manifest-sha256",seal],required=False)
    phase("audit",["--manifest-sha256",seal],required=False)
    study=checked["result"]["run"]
    # Export the frozen evidence before removing any component. The independent verifier
    # reads only these files and has no access to the implementation or its API returns.
    subprocess.run([sys.executable,str(ROOT/"export_mixed.py"),"--run",args.generation,"--study",study,
                    "--model-job",job,str(output/"completed-workload")],check=True)
    verifier=ROOT.parent/"study/inspect_mixed.py"
    with (output/"independent-workload.json").open("xb") as out:
        independent=subprocess.run([sys.executable,str(verifier),str(output/"completed-workload"),
                                    "--manifest-sha256",seal],stdout=out)
    print(json.dumps(dict(study=study,model_job=job,service=service,seal=seal,independent_exit=independent.returncode,
                          actions="preserve model for selective cleanup and cancellation probe")))


if __name__=="__main__":
    main()
