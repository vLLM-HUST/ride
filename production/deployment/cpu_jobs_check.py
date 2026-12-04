"""Exercise content binding and conditional ownership against a real local Ray Jobs API."""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
import urllib.error
import urllib.request

from release import ROOT, access, owned_job, fetch_job, stage, code_for


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


def main():
    import secrets
    token=secrets.token_hex(32)
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=token,RAY_USAGE_STATS_ENABLED="0",
                      NO_PROXY="127.0.0.1,localhost",PATH=str(Path(sys.executable).parent)+os.pathsep+os.environ["PATH"])
    import ray
    from ray.job_submission import JobSubmissionClient
    if ray.__version__!="2.60.0":raise ValueError("Require exact Ray 2.60.0")
    with tempfile.TemporaryDirectory(prefix="pd",dir="/tmp") as tmp:
        context=ray.init(address="local",num_cpus=1,num_gpus=0,include_dashboard=True,
                         _node_ip_address="127.0.0.1",dashboard_port=available_port(),_temp_dir=tmp,
                         object_store_memory=90*1024*1024,log_to_driver=False)
        endpoint="http://"+context.address_info["webui_url"]
        jobs=JobSubmissionClient(endpoint,headers={"Authorization":"Bearer "+token})
        def api(path,data=None):
            req=urllib.request.Request(endpoint+path,data=json.dumps(data).encode() if data else None,
                 headers={"Content-Type":"application/json","Authorization":"Bearer "+token})
            try:
                with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)
            except urllib.error.HTTPError as e:
                if e.code==404:raise RuntimeError("exit 22: HTTP 404") from None
                raise
        def submit(name,source):
            return jobs.submit_job(submission_id=name,entrypoint=access.lifecycle.entrypoint(name,source),entrypoint_num_cpus=0)
        access.api=api;access.submit=submit
        def wait(name,status):
            until=time.monotonic()+100
            while time.monotonic()<until:
                row=fetch_job(name)
                if row and row["status"]==status:return row
                if row and row["status"]=="FAILED":raise RuntimeError(jobs.get_job_logs(name)[-400:])
                time.sleep(.5)
            raise TimeoutError(name)
        prefix="prod-check-"+secrets.token_hex(5)
        sentinel=prefix+"-sentinel"
        code="import time;print('SENTINEL_LIVE',flush=True);time.sleep(600)"
        try:
            owned_job(sentinel,code,True)
            wait(sentinel,"RUNNING")
            run="prod-"+secrets.token_hex(8)
            payload=secrets.token_hex(40000)
            from hashlib import sha256
            digest=sha256(payload.encode()).hexdigest()
            capsule=dict(profile={"shared":tmp},driver="def launch(profile, embedded, member, checks, run):\n import hashlib\n print('STAGED '+hashlib.sha256(member.encode()).hexdigest())",
                         embedded={},member=payload,checks={})
            stage(run,capsule)
            name="ride-"+run
            owned_job(name,code_for(run,capsule),True)
            wait(name,"SUCCEEDED")
            if "STAGED "+digest not in jobs.get_job_logs(name).splitlines():raise ValueError("Staged capsule digest mismatch")
            records=[]
            versions=("0.3.5rc1","0.3.5rc2","0.3.5rc1")
            for version in versions:
                name=prefix+"-"+str(len(records))
                artifact=ROOT/"production/wheels"/("ride_control_plane-"+version+"-py3-none-any.whl")
                wheel_sha=sha256(artifact.read_bytes()).hexdigest()
                source=f"""import hashlib,sys,time
from pathlib import Path
wheel=Path({str(artifact)!r})
if hashlib.sha256(wheel.read_bytes()).hexdigest()!={wheel_sha!r}:raise ValueError("Wheel hash differs")
sys.path.insert(0,str(wheel))
import importlib.metadata as md
import ride.sdk
version=md.version("ride-control-plane")
if version!={version!r} or not ride.sdk.__file__.startswith(str(wheel)+"/"):raise ValueError("Unexpected SDK import origin")
print("VERSION "+version,flush=True)
time.sleep(600)
"""
                owned_job(name,source,True)
                row=wait(name,"RUNNING")
                deadline=time.monotonic()+30
                while "VERSION "+version not in jobs.get_job_logs(name).splitlines():
                    if time.monotonic()>deadline:raise TimeoutError("Job marker missing")
                    time.sleep(.25)
                again=owned_job(name,source,True)
                if again["submission_id"]!=row["submission_id"]:raise ValueError("Duplicate identity")
                try:owned_job(name,"wrong source")
                except ValueError:rejected=True
                else:raise ValueError("Bound-source conflict accepted")
                jobs.stop_job(name)
                wait(name,"STOPPED")
                if wait(sentinel,"RUNNING")["submission_id"]!=sentinel:raise ValueError("Sentinel lost")
                records.append(dict(job=name,wheel_sha256=wheel_sha,output="VERSION "+version,replay=again["submission_id"],conflict_rejected=rejected,
                                    terminal="STOPPED",unrelated_job=sentinel,unrelated_status="RUNNING"))
            print(json.dumps(dict(scope="CPU Ray Jobs management transport only",ray=ray.__version__,devices=0,staged_job="ride-"+run,staged_bytes=len(payload),stage_sha256=digest,observations=records),indent=2))
        finally:
            try:jobs.stop_job(sentinel);wait(sentinel,"STOPPED")
            finally:ray.shutdown()


if __name__=="__main__":main()
