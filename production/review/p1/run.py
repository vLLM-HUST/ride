"""Start a new loopback-only, CPU-only Ray cluster and real RIDE manager. No remote endpoints accepted."""
import argparse
import hashlib
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from http.client import RemoteDisconnected
from importlib.metadata import version
from pathlib import Path
from urllib.error import URLError
from uuid import uuid4

from ride.sdk import ApiError, PeerClient, RideClient, make_action, verify_action_result


def temporary_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


def wait(read):
    end = time.monotonic() + 90
    while time.monotonic() < end:
        try:
            value = read()
            if value:
                return value
        except (URLError, ConnectionError, ApiError):
            pass
        time.sleep(.25)
    raise TimeoutError("Operational probe exceeded 90s")


def run(output, wheel):
    from zipfile import ZipFile
    output.mkdir(exist_ok=False,parents=True)
    with tempfile.TemporaryDirectory(prefix="p1-",dir="/tmp") as temp:
        root=Path(temp).resolve()
        plugins=root/"plugins"
        with ZipFile(wheel) as archive:
            archive.extractall(plugins)
        os.environ.update(PYTHONPATH=str(plugins),NO_PROXY="127.0.0.1,localhost",RAY_USAGE_STATS_ENABLED="0",
                          PATH=str(Path(sys.executable).parent)+os.pathsep+os.environ["PATH"],
                          RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=secrets.token_urlsafe(48))
        os.environ.pop("RAY_ADDRESS",None)
        import ray
        assert ray.__version__=="2.60.0" and version("ride-control-plane")=="0.3.5rc2"
        namespace="p1-"+uuid4().hex
        ctx=ray.init(address="local",namespace=namespace,num_cpus=1,num_gpus=0,include_dashboard=True,
                     _node_ip_address="127.0.0.1",_temp_dir=str(root/"r"),dashboard_port=temporary_port(),
                     object_store_memory=90*1024*1024,log_to_driver=False)
        def emit(stage,**data):
            with (output/"events.jsonl").open("a") as f:
                print(json.dumps({"time":time.time(),"stage":stage,**data}),file=f,flush=True)
        resources=ray.cluster_resources()
        assert resources.get("CPU")==1 and not (resources.keys() & {"GPU","NPU"})
        dash="http://"+ctx.address_info["webui_url"]
        jobs=PeerClient(dash,token=os.environ["RAY_AUTH_TOKEN"],timeout=5)
        def tokenfile(name):
            path=root/name
            with os.fdopen(os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"w") as f:
                f.write(secrets.token_urlsafe(48))
            return path
        manager_key,writer_key=tokenfile("manager.token"),tokenfile("writer.token")
        base="http://127.0.0.1:"+str(temporary_port())
        endpoint="http://127.0.0.1:"+str(temporary_port())
        api=RideClient(base,token=manager_key.read_text(),timeout=10)
        peer=PeerClient(endpoint,token=writer_key.read_text(),timeout=10)
        cname="cpu-journal"
        config=root/"manager.json"
        config.write_text(json.dumps(dict(name=namespace,workspace=namespace,deployment="ray",state_file=str(root/"manager-state.json"),
                                          ray_address=dash,production_writes=True,management_token_file=str(manager_key))))
        journal=root/"journal.sqlite"
        physical=root/"effects.jsonl"
        physical.touch()
        cfg=root/"mod.json"
        cfg.write_text(json.dumps(dict(schema="ride.controller/v1",id=cname,role="p1-journal-probe",endpoint=endpoint,
                                       state_file=str(journal),token_file=str(writer_key),writer="operator",
                                       deployment="owned-cpu-file")))
        spec=dict(id=cname,type="p1-journal-probe",endpoint=endpoint,num_cpus=.1,num_gpus=0,configuration=str(cfg),
                  configuration_sha256=hashlib.sha256(cfg.read_bytes()).hexdigest(),
                  runtime_env={"env_vars":{"PYTHONPATH":str(plugins),"RAY_NAMESPACE":namespace}})
        def snapshot():
            with sqlite3.connect(f"file:{journal}?mode=ro",uri=True) as db:
                ledger=db.execute("SELECT id,status,result FROM operations ORDER BY created").fetchall()
                revision=db.execute("SELECT value FROM metadata WHERE key='state'").fetchone()
            return {"file":[json.loads(l) for l in physical.read_text().splitlines()],"inode":physical.stat().st_ino,
                    "ledger":ledger,"metadata":revision}
        def job(job_id):
            return jobs.get("/api/jobs/"+job_id)["status"]
        def failed(label,fn,code,check=None):
            before=snapshot()
            try:
                fn()
            except ApiError as error:
                assert error.status==code,(error.status,str(error))
                if check: assert check in str(error), str(error)
                after=snapshot()
                assert after==before
                emit(label,http=error.status,error=str(error),before=before,after=after)
            else:
                raise AssertionError(label+" unexpectedly succeeded")
        proc=None
        with (root/"manager.log").open("w") as log:
            try:
                proc=subprocess.Popen([sys.executable,"-m","ride","serve","--listen",base.split("//")[1],"--config",str(config)],
                                      stdout=log,stderr=log)
                wait(lambda:api.get("/healthz").get("status")=="ok")
                initial=api.controllers.start(cname,spec,operation_id="first-job",expected_job_id=None)["job_id"]
                wait(lambda:peer.get("/health")["status"]=="ok")
                assert job(initial)=="RUNNING"
                mod_status=peer.get("/status")
                assert mod_status["namespace"]==namespace
                emit("environment",mod_status=mod_status,namespace=namespace,resources=resources,manager=base,dashboard=dash,mod=endpoint,
                     job=initial,ray=ray.__version__,core=version("ride-control-plane"),probe_wheel_sha256=hashlib.sha256(wheel.read_bytes()).hexdigest())
                snap=peer.get("/state")
                def action(s,id,value):
                    return make_action(s,"append",{"value":value},operation_id=id,actor_id="operator")
                ok=action(snap,"first","one")
                failed("unauthorized-management",lambda:RideClient(base,token="invalid").controllers.stop(cname,expected_job_id=initial),403)
                failed("wrong-job",lambda:api.controllers.stop(cname,expected_job_id="other-job"),409)
                assert job(initial)=="RUNNING"
                failed("unauthorized-action",lambda:PeerClient(endpoint,token="invalid").post("/actions",ok),403)
                failed("foreign-owner",lambda:peer.post("/actions",dict(ok,owner_uid="other")),409)
                result=verify_action_result(ok,peer.post("/actions",ok))
                assert [r["value"] for r in snapshot()["file"]]==["one"]
                failed("stale-version",lambda:peer.post("/actions",action(snap,"old","duplicate")),409,"version")
                failed("conflicting-operation",lambda:peer.post("/actions",dict(ok,parameters={"value":"conflict"})),409,"conflict")
                before=snapshot()
                assert verify_action_result(ok,peer.post("/actions",ok))==result and snapshot()==before
                emit("same-generation-replay",result=result,before=before,after=snapshot())
                ambiguous=action(peer.get("/state"),"uncertain","interrupt-before-receipt")
                try:
                    peer.post("/actions",ambiguous)
                except (RemoteDisconnected,URLError,ConnectionError) as error:
                    emit("transport-ended",exception=type(error).__name__)
                else:
                    raise AssertionError("Crash did not break HTTP")
                wait(lambda:job(initial)=="FAILED")
                before=snapshot()
                assert [r["value"] for r in before["file"]]==["one","interrupt-before-receipt"]
                assert before["ledger"][-1]==("uncertain","UNKNOWN",None)
                second=api.controllers.start(cname,spec,operation_id="replacement",expected_job_id=initial)["job_id"]
                assert second!=initial
                wait(lambda:peer.get("/health")["status"]=="ok")
                failed("uncertain-replay-after-fault",lambda:peer.post("/actions",ambiguous),409,"unknown")
                assert verify_action_result(ok,peer.post("/actions",ok))==result and before==snapshot()
                emit("completed-replay-after-replacement",job0=initial,status0=job(initial),job1=second,status1=job(second),
                     result=result,before=before,after=snapshot())
                api.controllers.stop(cname,expected_job_id=second)
                wait(lambda:job(second)=="STOPPED")
                emit("release",job0=job(initial),job1=job(second),files=snapshot())
                (output/"effects.jsonl").write_bytes(physical.read_bytes())
                with sqlite3.connect(f"file:{journal}?mode=ro",uri=True) as db, sqlite3.connect(output/"journal.sqlite") as archive:
                    db.backup(archive)
            finally:
                if proc:
                    proc.terminate()
                    proc.wait(timeout=15)
                ray.shutdown()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("wheel",type=Path)
    args=parser.parse_args()
    run(args.output.resolve(),args.wheel.resolve())
