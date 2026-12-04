"""Verify an actual three-way calibration negative and reclaim just that capacity study."""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

from bridge import ARTIFACT,BASE,HERE,STUDY,TOOLS,VARIANT,check,current,get,keep,read,sha
from devices import physical
from variant import idle


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ("expected-run","expected-runtime","expected-binding","stock-capsule","bootstrap-capsule"):
        p.add_argument("--"+n,required=True)
    a=p.parse_args()
    check(all(re.fullmatch("[0-9a-f]{64}",s) for s in (a.expected_binding,a.stock_capsule,a.bootstrap_capsule)),
          "exact binding and originally submitted capsules required")
    active,token=current(a.expected_run)
    run=active["run"]
    home=ARTIFACT/run;matrix=STUDY/run;root=matrix/"study"
    initial=read(home/"binding-receipt.json")
    facts=dict(run=run,runtime=a.expected_runtime,binding=a.expected_binding,calibration_scope=initial["run"])
    check(sha(root/"binding.json")==a.expected_binding and initial["native_owner"]["runtime"]==a.expected_runtime,"different study")
    state=read(matrix/"orchestration/checkpoint.json")
    check(state["study"]==facts and state["phase"]=="ERROR" and not state.get("completed") and
          "calibration did not bracket capacity" in state["error"] and not (root/"frozen.json").exists()
          and not list(root.glob("r[0-9]-*")),"the frozen performance campaign is not an unbracketed negative")
    sys.path.insert(0,str(TOOLS))
    from measure import freeze
    try:freeze(root)
    except ValueError as err:
        check(str(err)=="calibration did not bracket capacity","independent freeze failed for another reason")
    else:raise ValueError("a sustainable base exists; keep the formal experiment")
    from audit import batch
    from measure import calibration_plan
    import ray
    import access_records
    ray.cloudpickle.register_pickle_by_value(access_records)
    point=root/"cal-0"
    if not (point/"replica-access.json").exists():
        access_records.collect(point,active["gcs"])
    results={"instrumented":batch(root,calibration_plan(0))}
    for mode in (0,1):
        profile=home/"stock-controls"/("calibration-stock-proxy-"+str(mode))
        r=batch(profile/"study",calibration_plan(0))
        check(read(profile/"cal-0-paired.json")["stock"]==r,"stock raw observations changed")
        results["stock-"+str(mode)]=r
    check(all(not r["sustainable"] and r["arrivals"]==60 for r in results.values()),
          "one or more measured baselines has a sustainable first rate")
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    checkpoint_job=jobs.get_job_info(state["job"])
    check(checkpoint_job.status.value=="FAILED" and Path(shlex.split(checkpoint_job.entrypoint)[2]).parent.name==a.bootstrap_capsule,
          "the failed matrix Job belongs to a different capsule")
    boot="ride-p6-bootstrap-"+run.split("-")[-1]+"-"+VARIANT[:12]
    check(jobs.get_job_status(boot).is_terminal(),"the parent still owns cleanup")
    stock="ride-stock-controls-"+run.split("-")[-1]+"-"+VARIANT[:12]
    j=jobs.get_job_info(stock);script=BASE/"p6-capsules"/a.stock_capsule/"shadow.py"
    expected=[sys.executable,"-u",str(script),"run","--expected-run",run,"--expected-runtime",a.expected_runtime]
    check(shlex.split(j.entrypoint)==expected and sha(script.parent/"p6-candidate.json")==VARIANT and
          not list((home/"stock-controls").glob("stock-proxy-*")),"stock Job identity or actual measurements differ")
    if not j.status.is_terminal():jobs.stop_job(stock)
    stop_at=time.monotonic()+90
    while not jobs.get_job_status(stock).is_terminal():
        check(time.monotonic()<stop_at,"waiting stock Job did not stop");time.sleep(.5)
    selected=state["owner"]
    check(selected and selected["mode"]=="native","unknown failing calibration owner")
    source=BASE/"p6-capsules"/a.bootstrap_capsule
    arguments=["--expected-run",run,"--expected-runtime",a.expected_runtime,"--expected-binding",a.expected_binding,
               "--calibration-scope",facts["calibration_scope"],"--mode","native","--operation",selected["operation"]]
    # The source-pinned shape command verifies the original driver, exact Serve epoch and device BDFs.
    scope=matrix/"generations"/selected["scope"]
    config=scope/"config.json"
    check(read(scope/"launch-intent.json")["config"]==sha(config),"model launch configuration changed")
    paths=read(config)["args"]["llm_configs"][0]["runtime_env"]["env_vars"]["PYTHONPATH"].split(os.pathsep)
    cann=[path for path in paths if path.startswith("/usr/local/Ascend/") and ".." not in Path(path).parts]
    environ=dict(os.environ,PYTHONPATH=os.pathsep.join(cann))
    proc=subprocess.run([sys.executable,str(source/"shape.py"),"stop",*arguments],env=environ,capture_output=True,text=True)
    if proc.returncode:
        raise RuntimeError("scoped shape release failed: "+proc.stderr.replace(token,"[REDACTED]")[-1100:])
    released=json.loads(proc.stdout.splitlines()[-1])
    idle(active,token,a.expected_runtime)
    devs=physical(ray,read(HERE/"npu-pods.json"),read(root/"binding.json")["npu_devices"])
    check(len(devs)==4 and not any(d["processes"] for d in devs),"hardware remains occupied")
    remaining=[dict(job=x.submission_id,status=x.status.value) for x in jobs.list_jobs()
               if x.submission_id and not x.status.is_terminal()]
    files=("run.json","requests.jsonl","resources.jsonl","before.json","after.json","npu-attestation.json","replica-access.json")
    receipt=dict(study=facts,results=results,primary_raw={name:sha(point/name) for name in files},frozen=False,formal_windows=0,stock_windows=0,model_removed=released,
                 stock_job=stock,stock_status=jobs.get_job_status(stock).value,devices=devs,remaining=remaining)
    keep(home/"unbracketed-release.json",receipt);print(json.dumps(receipt))


if __name__=="__main__":main()
