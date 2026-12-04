"""Retire the exact .6 graph candidate whose successful Request calls lost their model trace IDs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from bridge import ARTIFACT,BASE,HERE,STUDY,TOOLS,VARIANT,check,current,get,keep,read,sha
from devices import physical
from shape import manager
from variant import idle


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("expected-run","expected-runtime","expected-binding","manifest-sha256",
              "expected-coordinator","execution-capsule","stock-capsule","management-job"):
        p.add_argument("--"+k,required=True)
    a=p.parse_args();active,token=current(a.expected_run)
    campaign=STUDY/a.expected_run;root=campaign/"study"
    check(sha(root/"frozen.json")==a.manifest_sha256 and sha(root/"binding.json")==a.expected_binding,"changed frozen experiment")
    cp=read(campaign/"orchestration/checkpoint.json")
    guard=read(campaign/"orchestration/request-identity-pause-7-before-coordinator-handoff.json")
    check(guard["old_job"]==cp["job"]==a.expected_coordinator and cp["study"]["runtime"]==a.expected_runtime and
          guard["old_capsule"]==a.execution_capsule and guard["completed"]==7,"the expected scoped boundary was not retired")
    import ray
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    api=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    check(api.get_job_status(a.expected_coordinator).is_terminal(),"matrix still active")
    sys.path.insert(0,str(TOOLS))
    from audit import batch
    from campaign import validate_manifest
    from measure import freeze,summary
    manifest=validate_manifest(read(root/"frozen.json"))
    check(freeze(root)==manifest,"source calibration differs")
    selected=manifest["jobs"][:7]
    journal=read(campaign/"9460-formal.json")
    check(journal["seal"]==a.manifest_sha256 and journal["completed"]==[r["key"] for r in selected],"unexpected measured prefix")
    check(not (root/manifest["jobs"][7]["key"]).exists() and not (root/("setup-"+manifest["jobs"][7]["key"])).exists(),
          "the second affected Request window was started")
    original=[]; failed=[]
    for item in selected:
        name=item["key"];folder=root/name
        files={n:sha(folder/n) for n in ("before.json","after.json","run.json","requests.jsonl","resources.jsonl","npu-attestation.json","replica-access.json")}
        try:result=batch(root,item)
        except ValueError as e:
            check(item["arm"]=="ride-request" and str(e)=="unmatched client request IDs in server access logs","separate evidence failure")
            result=dict(**summary(folder),evidence_failure=str(e))
            failed.append(name)
        original.append(dict(key=name,measurement=result,files=files))
    check(failed==["r0-n1-m0-ride-request"],"different failure under .6")
    owner=cp["owner"]
    check(owner["mode"]=="capacity" and owner["operation"]=="window-5","unknown live owner")
    scope=campaign/"generations"/owner["scope"]
    service="ride-v01-9460-p6"
    client,state,cred=manager(active,token)
    check(cred.parent.name==a.management_job and state["run_id"]==a.expected_runtime,"wrong manager")
    spec=read(cred.parent/"runtime.json")["specs"]["model_services"][service]
    config=read(scope/"config.json")
    check(sha(Path(spec["configuration"]))==spec["configuration_sha256"] and
          sha(scope/"config.json")==read(scope/"job-owner.json")["config"],"model configuration drift")
    paths=config["args"]["llm_configs"][0]["runtime_env"]["env_vars"]["PYTHONPATH"].split(os.pathsep)
    cann=[x for x in paths if x.startswith("/usr/local/Ascend/") and ".." not in Path(x).parts]
    registered_path=spec["runtime_env"]["env_vars"]["PATH"]
    prefix=str(BASE/"venv/bin")+os.pathsep
    check(registered_path.startswith(prefix),"unexpected executable search path")
    env=dict(os.environ,PATH=registered_path[len(prefix):],PYTHONPATH=os.pathsep.join(cann))
    source=BASE/"p6-capsules"/a.execution_capsule/"shape.py"
    check(source.resolve()==source and sha(source)==sha(HERE/"shape.py"),"retirement shape source differs")
    stopped=subprocess.run([sys.executable,str(source),"stop","--expected-run",a.expected_run,
            "--expected-runtime",a.expected_runtime,"--expected-binding",a.expected_binding,
            "--calibration-scope",cp["study"]["calibration_scope"],"--mode","capacity","--operation",owner["operation"]],
            env=env,capture_output=True,text=True)
    if stopped.returncode:
        raise RuntimeError("scoped application retirement failed: "+stopped.stderr.replace(token,"[redacted]")[-1200:])
    stock="ride-stock-controls-"+a.expected_run.split("-")[-1]+"-"+VARIANT[:12]
    shadow=api.get_job_info(stock)
    stock_source=BASE/"p6-capsules"/a.stock_capsule/"shadow.py"
    check(shlex.split(shadow.entrypoint)==[sys.executable,"-u",str(stock_source),"run","--expected-run",a.expected_run,
          "--expected-runtime",a.expected_runtime] and not list((ARTIFACT/a.expected_run/"stock-controls").glob("stock-proxy-*")),
          "stock control is not the original unstarted comparison")
    if not shadow.status.is_terminal():api.stop_job(stock)
    end=time.monotonic()+120
    while not api.get_job_status(stock).is_terminal():
        check(time.monotonic()<end,"stock companion did not exit");time.sleep(.5)
    idle(active,token,a.expected_runtime)
    devs=physical(ray,read(HERE/"npu-pods.json"),read(root/"binding.json")["npu_devices"])
    remaining=[j.submission_id for j in api.list_jobs() if j.submission_id and not j.status.is_terminal()]
    check(remaining==[a.management_job] and len(devs)==4 and not any(d["processes"] for d in devs),"workspace still busy")
    receipt=dict(schema="ride.9460.trace-retirement/v1",generation=a.expected_run,runtime=a.expected_runtime,
        management_job=a.management_job,seal=a.manifest_sha256,binding=a.expected_binding,
        primary=dict(job=a.expected_coordinator,status=api.get_job_status(a.expected_coordinator).value,completed=7,
                     planned=324,gate="FAIL",measured_windows=original),
        stock=dict(job=stock,status=api.get_job_status(stock).value,completed=0,planned=162,gate="NOT RUN"),
        blocking_reason="The .6 Request path did not forward the client's X-Request-ID. No deterministic join exists to actual model replica logs.",
        available_npu=4,applications={},submitted_jobs=remaining,devices=devs,model_removal=json.loads(stopped.stdout.splitlines()[-1]))
    keep(ARTIFACT/a.expected_run/"trace-identity-retired.json",receipt)
    print(json.dumps(receipt))


if __name__=="__main__":
    os.umask(0o077)
    main()
