"""Finish one formal qualification on the same managed model before releasing its four NPUs."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


HERE=Path(__file__).resolve().parent


def read(path):
    return json.loads(path.read_bytes())


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ("generation","runtime","revision","model-7b","capsule","candidate-lock","out"):
        parser.add_argument("--"+key,required=True)
    parser.add_argument("--operation-suffix",choices=["","-reconnect"],default="")
    args=parser.parse_args()
    folder=Path(args.out)
    evidence=folder/"completed-workload"
    before=read(evidence/"manifest.json")
    started=read(folder/"operate_dual-start.json")
    lock=read(Path(args.candidate_lock))
    if (before["run"]!=args.generation or before["model_job"]!=started["job_id"]
            or read(folder/"request-candidate.json")!=lock or not (folder/"independent-workload.json").is_file()):
        raise ValueError("missing complete formal evidence or model ownership")
    job=before["model_job"]
    common=["--expected-run",args.generation,"--expected-runtime",args.runtime,"--expected-model-job",job,
            "--require-request-metrics","--require-geometry","--require-engine-sampler","--request-wheel-sha256",lock["sha256"]]
    def run(name,script,argv,required=True):
        cmd=[sys.executable,str(script),*argv]
        with (folder/(name+".json")).open("xb") as stdout,(folder/(name+".stderr")).open("xb") as stderr:
            result=subprocess.run(cmd,stdout=stdout,stderr=stderr)
        with (folder/"final-operations.jsonl").open("a") as log:
            log.write(json.dumps(dict(operation=name,command=cmd,exit_code=result.returncode))+"\n")
        if required and result.returncode:
            raise RuntimeError(name+" failed; see scoped operation receipt")
        return result.returncode
    mixed=HERE.parent/"study/operate_mixed.py"
    run("cancel-wait",mixed,["cancel-wait",*common,"--operation",args.revision+"-cancel-wait"+args.operation_suffix],required=False)
    run("removed",mixed,["remove",*common,"--operation",args.revision+"-remove"+args.operation_suffix])
    base=["--generation",args.generation,"--runtime",args.runtime,"--model-job",job,"--model-service",started["id"],
          "--operation",args.revision+"-p8","--capsule",args.capsule]
    if run("p8",HERE/"operate_sdk_acceptance.py",base,required=False)==0:
        run("p8-uninstalled",HERE/"operate_sdk_acceptance.py",[*base,"--test-uninstall"],required=False)
    run("cancel",mixed,["cancel",*common,"--operation",args.revision+"-cancel"],required=False)
    run("export",HERE/"export_mixed.py",["--run",args.generation,"--study",before["study"],"--model-job",job,str(folder/"after-teardown")])
    run("stopped",HERE/"operate_dual.py",["stop","--expected-runtime",args.runtime,"--expected-generation",args.generation,
            "--model-7b",args.model_7b,"--profile","three-mod","--binding-revision",args.revision,"--request-metrics",
            "--engine-geometry","--engine-sampler","--request-wheel-sha256",lock["sha256"]])
    run("released-drivers",HERE/"read_devices.py",["--expected-run",args.generation,"--target",str(evidence/"mixed-target.json"),"--require-idle"])


if __name__=="__main__":
    main()
