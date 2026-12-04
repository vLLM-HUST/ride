"""Bind a distinct Request telemetry candidate and run the unchanged four-card study after handoff."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import time

from bridge import (APP,ARTIFACT,BASE,CANDIDATE,HERE,MGMT,NATIVE_SOURCE,STUDY,TOOLS,VARIANT,
                    check,current,get,keep,private,read,release_versions,sha)
from shape import manager
from supervisor import invoke


def stage():
    descriptor=read(CANDIDATE)
    wheel=HERE/descriptor["wheel"]
    check(sha(wheel)==descriptor["sha256"],"candidate wheel changed")
    private(ARTIFACT)
    with (ARTIFACT/"stage.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        overlay=ARTIFACT/"packages"
        if not overlay.exists():
            with tempfile.TemporaryDirectory(dir=ARTIFACT) as temp:
                dest=Path(temp)/"target"
                subprocess.run([sys.executable,"-m","pip","install","--no-index","--no-deps","--no-compile",
                                "--disable-pip-version-check","--target",str(dest),str(wheel)],check=True)
                os.rename(dest,overlay)
        private(NATIVE_SOURCE)
        for name in ("p6-candidate.json","serve_qwen.py","job.py"):
            dest=NATIVE_SOURCE/name
            if not dest.exists():dest.write_bytes((HERE/name).read_bytes())
            check(not dest.is_symlink() and sha(dest)==sha(HERE/name),"native candidate source changed")
    return release_versions()["request_mod"]


def idle(active,token,runtime):
    _,state,_=manager(active,token)
    check(state["run_id"]==runtime,"different RIDE Runtime")
    check(not get(active["dashboard"]+"/api/serve/applications/",token)["applications"],"another Serve application still owns the workspace")
    check(not any(x.get("job_status") in ("RUNNING","PENDING") for k in ("controllers","model_services")
                  for x in state[k]),"active Mod or model Job still owns the workspace")
    import ray
    ray.init(address=active["gcs"],ignore_reinit_error=True,logging_level="ERROR")
    check(ray.available_resources().get("NPU")==4,"four NPUs not available")


def wait(fn,seconds=900):
    deadline=time.monotonic()+seconds
    while True:
        try:return fn()
        except (KeyError,ValueError,RuntimeError,FileNotFoundError) as exc:
            if time.monotonic()>=deadline:raise RuntimeError("readback failed before operational deadline") from exc
            time.sleep(5)


def run(active,token,runtime,home):
    from urllib.request import Request,build_opener,ProxyHandler
    handoff=home/"handoff.json"
    while not handoff.exists():time.sleep(5)
    check(read(handoff)==dict(run=active["run"],runtime=runtime,variant=VARIANT),"wrong handoff")
    stage()
    idle(active,token,runtime)
    if read(CANDIDATE).get("engine_profile"):
        from graph_probe import run as stock_graph_probe
        stock_graph_probe(active,token,runtime,home)
    native=[sys.executable,str(NATIVE_SOURCE/"job.py")]
    def smoke(action):
        subprocess.run([*native,action,"--gcs",active["gcs"]],check=True)
    smoke("submit")
    def ready():
        owner=read(NATIVE_SOURCE/("owner-"+active["run"]+".json"))
        check(owner["app"]==APP,"foreign model")
        job=APP+"-"+owner["sha256"][:12]
        logs=get(active["dashboard"]+"/api/jobs/"+job+"/logs",token)["logs"]
        check(any(line.startswith("RIDE_9460_READY ") for line in logs.splitlines()),"native stream and chat have not completed")
        return owner
    wait(ready)
    if read(CANDIDATE).get("server_class"):
        from proxy_mode import attest,attest_server
        keep(home/"native-proxy-readback.json",attest(active,token,0,APP))
        keep(home/"native-server-class.json",attest_server(active,token,APP,False))
    raw=invoke("bridge","bind","--expected-run",active["run"])
    bound=json.loads(next(l[len("RIDE_STUDY "):] for l in raw.splitlines() if l.startswith("RIDE_STUDY ")))
    seal=bound["binding_sha256"]
    invoke("bridge","verify","--expected-run",active["run"],"--expected-binding",seal)
    keep(home/"binding-receipt.json",bound)
    smoke("remove")
    wait(lambda:idle(active,token,runtime),180)
    if read(CANDIDATE).get("engine_sampler"):
        from shadow import run_mode,stock_config
        from shape import arm_configuration
        from proxy_mode import configure
        from ray.job_submission import JobSubmissionClient
        os.environ.pop("RAY_ADDRESS",None)
        jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
        original=STUDY/active["run"]/"study"
        scope=original.parent/"generations"/bound["run"]
        cfg=stock_config(arm_configuration(read(scope/"models.json"),"native","baseline-controls"),"ride-v01-9460-p6")
        directory=private(home/"stock-controls")
        prior_environment={k:os.environ.get(k) for k in ("RIDE_RUN_DIR","RIDE_CAMPAIGN_DIR","RIDE_SHAPE","RIDE_HARDWARE_PROFILE","RIDE_APPLICATION")}
        try:
            for mode in (1,0):
                run_mode(mode,active,token,runtime,directory,original,None,read(scope/"ready.json"),jobs,cfg)
        finally:
            idle(active,token,runtime)
            keep(directory/"post-calibration-proxy.json",configure(active,token,runtime,0))
            for key,value in prior_environment.items():
                if value is None:os.environ.pop(key,None)
                else:os.environ[key]=value
    common=["--expected-run",active["run"],"--expected-runtime",runtime,"--expected-binding",seal]
    args=[*common,"--calibration-scope",bound["run"]]
    shape=[*args,"--mode","capacity","--operation","request-preflight"]
    invoke("shape","start",*shape)
    try:
        actual=wait(lambda:json.loads(invoke("shape","status",*shape).splitlines()[-1]))
        campaign=STUDY/active["run"]
        scope=campaign/"generations"/actual["scope"]
        root=campaign/"study"
        ready=read(scope/"ready.json")
        env=dict(os.environ,RIDE_RUN_DIR=str(scope),RIDE_CAMPAIGN_DIR=str(campaign),RIDE_SHAPE="capacity",
                 RIDE_DASHBOARD_URL=active["dashboard"],RIDE_MODEL_URL=ready["endpoint"],RIDE_APPLICATION=ready["application"])
        descriptor=read(CANDIDATE)
        if descriptor.get("server_class"):
            from late_geometry import delayed,replacement,sse_drain_precheck
            original=delayed(active,token,ready,home/"late-attach")
        cli=[sys.executable,str(TOOLS/"capacity_arm.py")]
        arguments=[str(root),"--scope",str(scope),"--key","request-preflight"]
        try:
            subprocess.run([*cli,"preflight",*arguments,"--manifest-sha256",seal],env=env,check=True)
            endpoint=read(root/"setup-request-preflight/arm.json")["endpoint"]
            body=dict(model="qwen-0.5b",messages=[dict(role="user",content="Name the capital of France.")],max_tokens=12,temperature=0)
            req=Request(endpoint+"/v1/chat/completions",data=json.dumps(body).encode(),headers={"Content-Type":"application/json"})
            with build_opener(ProxyHandler({})).open(req,timeout=None) as reply:chat=json.load(reply)
            check(chat["usage"]["completion_tokens"]>0 and chat["choices"][0]["message"]["content"],"Request preflight failed")
            keep(home/"request-chat.json",chat)
            if descriptor.get("server_class"):
                _,state,_=manager(active,token)
                selected,=[m for m in state["model_services"] if m["ready"] and m["job_id"]==ready["job"]]
                replacement(active,token,ready,root,home,original,selected)
                with build_opener(ProxyHandler({})).open(req,timeout=None) as reply:second=json.load(reply)
                check(second["usage"]["completion_tokens"]>0 and second["choices"][0]["message"]["content"],"replacement failed real Chat")
                keep(home/"replacement-chat.json",second)
                if descriptor.get("verify_sse_termination"):
                    sse_drain_precheck(endpoint,selected,scope,home/"sse-drain")
        finally:
            if (root/"setup-request-preflight").is_dir():subprocess.run([*cli,"remove",*arguments],env=env,check=True)
    finally:
        invoke("shape","stop",*shape)
    wait(lambda:idle(active,token,runtime),180)
    matrix=[*args,"--attempt","metrics-"+VARIANT[:10]]
    print(invoke("supervisor","submit",*matrix),flush=True)
    print(invoke("supervisor","handoff",*matrix),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("stage","submit","status","handoff","run"))
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    args=p.parse_args()
    check(VARIANT,"immutable candidate descriptor required")
    active,token=current(args.expected_run)
    _,state,_=manager(active,token)
    check(state["run_id"]==args.expected_runtime,"different RIDE Runtime")
    home=private(ARTIFACT/active["run"])
    if args.action=="run":
        run(active,token,args.expected_runtime,home);return
    if args.action=="stage":
        print(json.dumps(stage()));return
    if args.action=="handoff":
        check(not (home/"retirement-intent.json").exists(),"candidate retired")
        idle(active,token,args.expected_runtime)
        keep(home/"handoff.json",dict(run=active["run"],runtime=args.expected_runtime,variant=VARIANT));return
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    name="ride-p6-bootstrap-"+active["run"].split("-")[-1]+"-"+VARIANT[:12]
    entry=shlex.join([sys.executable,"-u",str(HERE/"variant.py"),"run","--expected-run",args.expected_run,
                      "--expected-runtime",args.expected_runtime])
    matches=[j for j in jobs.list_jobs() if j.submission_id==name]
    if args.action=="submit":
        if matches:check(matches[0].entrypoint==entry,"an earlier capsule already owns this candidate bootstrap")
        else:jobs.submit_job(submission_id=name,entrypoint=entry,entrypoint_num_cpus=0,entrypoint_resources={"node:__internal_head__":.001})
    actual=jobs.get_job_info(name)
    argv=shlex.split(actual.entrypoint)
    path=Path(argv[2])
    check(argv[:2]==[sys.executable,"-u"] and path.parent.parent==BASE/"p6-capsules" and path.name=="variant.py" and
          path.is_file() and not path.is_symlink() and sha(path.parent/"p6-candidate.json")==VARIANT and
          argv[3:]==["run","--expected-run",active["run"],"--expected-runtime",args.expected_runtime],"different bootstrap provenance")
    bound=home/"binding-receipt.json"
    result=dict(status=actual.status.value,job=name,variant=VARIANT,capsule=path.parent.name,
                operator_capsule=HERE.name,handoff=(home/"handoff.json").exists(),bound=bound.exists())
    if bound.exists():
        owner=read(bound)
        check(owner["private_run"]==active["run"] and owner["native_owner"]["runtime"]==args.expected_runtime,
              "binding receipt belongs to a different deployment")
        study=STUDY/active["run"]/"study"
        check(sha(study/"binding.json")==owner["binding_sha256"],"changed study binding")
        checkpoint=study.parent/"orchestration/checkpoint.json"
        result.update(binding=owner["binding_sha256"],calibration_scope=owner["run"],
                      preflight=(home/"request-chat.json").exists(),calibrated=sum((study/("cal-"+str(i))/"run.json").is_file() for i in range(9)),
                      frozen_sha256=sha(study/"frozen.json") if (study/"frozen.json").exists() else None)
        if checkpoint.exists():
            state=read(checkpoint)
            check(state["study"]["binding"]==owner["binding_sha256"],"different matrix checkpoint")
            result["matrix"]={k:state.get(k) for k in ("phase","completed","key","updated","error","job")}
            result["matrix"]["status"]=jobs.get_job_status(state["job"]).value
    print(json.dumps(result))


if __name__=="__main__":
    os.umask(0o077)
    main()
