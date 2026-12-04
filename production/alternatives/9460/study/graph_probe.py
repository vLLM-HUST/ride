"""Qualify native decode graph capture and real replay before binding a new capacity series."""
import hashlib
import json
import re
import shlex
import subprocess
import sys
import time

from bridge import BASE,CANDIDATE,HERE,NATIVE_SOURCE,check,get,keep,private,read,sha


def failure_record(info, log, error):
    """Retain identifiable backend errors without exporting full private Job logs."""
    names=re.compile(r"\b(?:[A-Za-z_][A-Za-z_0-9.]{0,100}(?:Error|Exception)|ACL_ERROR_[A-Z_0-9]+|E[HZ][0-9]{4}|EZ[0-9]{4})\b")
    trace=re.compile(r'File "(?:[^"]*/)?([a-zA-Z0-9_.-]+\.py)", line (\d+), in ([a-zA-Z0-9_<>]+)')
    frames=[]
    for number,line in enumerate(log.splitlines(),1):
        errors=sorted(set(names.findall(line)))
        frame=trace.search(line)
        if errors or frame:
            frames.append(dict(line=number,sha256=hashlib.sha256(line.encode()).hexdigest(),
                               symbols=errors,frame=list(frame.groups()) if frame else None))
    return dict(job=info.submission_id,status=info.status.value,driver=info.job_id,
                error_type=type(error).__name__,log_sha256=hashlib.sha256(log.encode()).hexdigest(),
                log_lines=len(log.splitlines()),diagnostics=frames[-100:])


def run(active,token,runtime,home):
    import ray
    from ray import serve
    from devices import physical
    from graph_evidence import verify
    from proxy_mode import attest_server
    from variant import idle
    from ray.job_submission import JobSubmissionClient

    policy=read(CANDIDATE)
    profile=policy["engine_profile"]
    pilot=dict(engine_profile=profile,probe_of=sha(CANDIDATE),runtime=runtime,private_run=active["run"],
               log_engine_metrics=policy["log_engine_metrics"],disable_log_stats=policy["disable_log_stats"])
    raw=(json.dumps(pilot,indent=2,sort_keys=True)+"\n").encode()
    probe_id=hashlib.sha256(raw).hexdigest()
    source=private(BASE/"p6-candidates"/probe_id/"native")
    out=private(home/"stock-graph-probe")
    for name in ("serve_qwen.py","job.py","p6-candidate.json"):
        data=raw if name=="p6-candidate.json" else (NATIVE_SOURCE/name).read_bytes()
        path=source/name
        if not path.exists():
            with path.open("xb") as handle:handle.write(data)
        check(not path.is_symlink() and path.read_bytes()==data,"stock probe source differs")
    idle(active,token,runtime)
    check(not (out/"model-job.json").exists(),"existing probe results must be retained")
    baseline=read(BASE/"p6-study"/active["run"]/"study/binding.json")
    devices=lambda:physical(ray,read(HERE/"npu-pods.json"),baseline["npu_devices"])
    initial=devices()
    check(not any(d["processes"] for d in initial),"unexpected NPU process before graph pilot")
    keep(out/"physical-before.json",initial)
    app="myc-ride-9460-p6-"+probe_id[:12]
    job=app+"-"+sha(source/"serve_qwen.py")[:12]
    entry=shlex.join([sys.executable,"-u",str(source/"serve_qwen.py"),"deploy","--gcs",active["gcs"]])
    api=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    check(not any(j.submission_id==job for j in api.list_jobs()),"stock graph probe Job already exists")
    subprocess.run([sys.executable,str(source/"job.py"),"submit","--gcs",active["gcs"]],check=True)
    keep(out/"model-job.json",dict(job=job,application=app,private_run=active["run"],runtime=runtime,
                                  source=sha(source/"serve_qwen.py"),profile=profile,entrypoint=entry))
    endpoint=active["dashboard"]+"/api/serve/applications/"
    try:
        end=time.monotonic()+1800
        while True:
            j=api.get_job_info(job)
            check(j.entrypoint==entry,"stock graph model Job owner differs")
            logs=api.get_job_logs(job)
            apps=get(endpoint,token)["applications"]
            check(set(apps)<={app},"foreign application appeared during stock graph startup")
            if app in apps and not (out/"application-owner.json").exists():
                configs=[json.loads(l.removeprefix("RIDE_9460_CONFIG ")) for l in logs.splitlines() if l.startswith("RIDE_9460_CONFIG ")]
                if len(configs)==1 and j.job_id and apps[app]["route_prefix"]=="/"+app:
                    check("server_cls" not in configs[0] and configs[0]["engine_kwargs"]["compilation_config"]==profile["engine_kwargs"]["compilation_config"] and
                          configs[0]["engine_kwargs"]["enforce_eager"] is False,"foreign stock graph configuration")
                    keep(out/"application-owner.json",dict(application=app,epoch=apps[app]["last_deployed_time_s"],
                        driver=j.job_id,job=job,source=sha(source/"serve_qwen.py"),configuration=configs[0]))
            check(not j.status.is_terminal(),"stock graph model Job failed")
            if any(line.startswith("RIDE_9460_READY ") for line in logs.splitlines()):break
            check(time.monotonic()<end,"stock graph model did not serve both real responses");time.sleep(5)
        class_rows=attest_server(active,token,app,True)
        check(all(row["engine"]["compilation_mode"]=="VLLM_COMPILE" and row["engine"]["graph_mode"]=="FULL_DECODE_ONLY"
                  and row["engine"]["enforce_eager"] is False and row["engine"]["capture_sizes"] for row in class_rows),
              "actual stock engine did not enable decode graphs")
        requests=[json.loads(l.removeprefix("RIDE_9460_RESPONSE ")) for l in logs.splitlines() if l.startswith("RIDE_9460_RESPONSE ")]
        check(len(requests)==2 and {r["stream"] for r in requests}=={True,False} and all(r["status"]==200 and
                    r["usage"]["completion_tokens"]>0 and r["output"] for r in requests),"missing real inference")
        keep(out/"effective-stock-engine.json",class_rows)
        keep(out/"requests.json",requests)
        keep(out/"graph-replay.json",verify(active,token,app,requests))
    except Exception as exc:
        info=api.get_job_info(job)
        keep(out/"failure.json",failure_record(info,api.get_job_logs(job),exc))
        raise
    finally:
        j=api.get_job_info(job)
        check(j.entrypoint==entry,"foreign stock model Job")
        apps=get(endpoint,token)["applications"]
        check(set(apps)<={app},"foreign Serve application")
        if app in apps:
            owner=source/("owner-"+active["run"]+".json")
            if owner.is_file():
                registered=read(owner)
                check(registered["job_id"]==j.job_id and registered["sha256"]==sha(source/"serve_qwen.py") and
                      registered["deployed"]==apps[app]["last_deployed_time_s"],"stock model owner differs")
            else:
                registered=read(out/"application-owner.json")
                check(registered["application"]==app and registered["driver"]==j.job_id and registered["job"]==job and
                      registered["source"]==sha(source/"serve_qwen.py") and registered["epoch"]==apps[app]["last_deployed_time_s"],
                      "no matching original application epoch for a partial graph start")
            serve.delete(app)
        if not j.status.is_terminal():api.stop_job(job)
        until=time.monotonic()+300
        while True:
            if api.get_job_status(job).is_terminal() and not get(endpoint,token)["applications"] and ray.available_resources().get("NPU")==4:
                after=devices()
                if not any(d["processes"] for d in after):break
            check(time.monotonic()<until,"stock pilot did not release all resources");time.sleep(2)
        keep(out/"physical-after.json",after)
