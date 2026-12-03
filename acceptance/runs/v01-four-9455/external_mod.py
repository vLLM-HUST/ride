"""G2 system check executed on an exclusively reserved Ray 2.60 head."""
import concurrent.futures
import hashlib
import json
import os
import secrets
import signal
import time
from pathlib import Path
from ride.sdk import PeerClient, StateClient, make_action
from ride.sdk.client import ApiError
from ride.scoped_actions import apply, grants_by_actor

def exercise(run, management, api, wait):
    receipts=run/"effects.jsonl"
    def record(event,data):
        with receipts.open("a") as f:f.write(json.dumps({"event":event,"unix":time.time(),"data":data})+"\n")
        print("OBSERVED",event,flush=True)
    def configfile(name,data):
        path=run/(name+".json")
        raw=json.dumps(data).encode()
        path.write_bytes(raw)
        return {"configuration":str(path),"configuration_sha256":hashlib.sha256(raw).hexdigest()}
    address="http://127.0.0.1"
    manage=address+":18676"
    owner=address+":18701"
    sample=address+":18702"
    model="ride-v01-program-model"
    model_url=address+":18671/"+model
    owner_id="ride-v01-request-owner"
    sample_id="ride-v01-queue-activation"
    held=[]
    def start(client,name,spec):
        spec.update(id=name,num_cpus=0,resources={"node:__internal_head__":0.001})
        job=client.start(name,spec,operation_id="start-"+name,expected_job_id=None)["job_id"]
        held.append((client,name,job))
        def ready():
            state=client.describe(name)
            if api.get_job_status(job).is_terminal():
                raise RuntimeError(name+" Job terminated: "+api.get_job_logs(job)[-1500:])
            return state.get("ready") is True
        wait(ready,480)
        record("ready",{"name":name,"job":job,"observed":client.describe(name)})
        return job
    def generate(pid):
        body={"model":"qwen","messages":[{"role":"user","content":"Name one color."}],"temperature":0,"max_tokens":16,"program_id":pid}
        peer=PeerClient(owner,timeout=None)
        reply=peer.post("/v1/chat/completions",body)
        assert reply["usage"]["completion_tokens"]>0 and reply["choices"][0]["message"]["content"]
        record("completion",reply)
        record("release",peer.post("/programs/release",{"program_id":pid}))
        return reply
    secret_dir=Path(os.environ["TMPDIR"])/"mod-credentials"
    secret_dir.mkdir(mode=0o700)
    def credential(name):
        path=secret_dir/name
        with path.open("x") as f:
            os.fchmod(f.fileno(),0o600);f.write(secrets.token_hex(32))
        return path
    writer=credential("writer");reader=credential("reader")
    config={"model_loading_config":{"model_id":"qwen","model_source":"/models/Qwen2.5-0.5B-Instruct"},"deployment_config":{"num_replicas":1},"engine_kwargs":{"enforce_eager":True,"enable_prefix_caching":True,"disable_log_stats":False,"max_model_len":1024,"num_gpu_blocks_override":96,"distributed_executor_backend":"ray"},"log_engine_metrics":False}
    try:
        model_job=start(management.models,model,dict(type="ray-serve-llm",endpoint=model_url,model="qwen",**configfile("model",{"id":model,"endpoint":model_url,"model_ids":["qwen"],"application_provider":{"provider":"request-throttling-model","options":config}})))
        common={"schema":"ride.controller/v1","ride_endpoint":manage}
        spec=dict(common,id=owner_id,role="requests",endpoint=owner,state_file=str(run/"owner.sqlite"),control_token_file=str(writer),observer_token_file=str(reader),scheduler_interval_seconds=1,metrics_interval_seconds=1,model_services={model:{"endpoint":model_url}})
        start(management.controllers,owner_id,dict(type="request-throttling-managed",endpoint=owner,**configfile("owner",spec)))
        readonly=PeerClient(owner,token=reader.read_text(),timeout=3)
        before=StateClient(readonly).observe_instance(model)
        assert before["state"]["phase"]=="inactive"
        record("before",before)
        spec=dict(common,id=sample_id,role="queue-activation",endpoint=sample,state_file=str(run/"sample.sqlite"),reader_token_file=str(reader),model_endpoint=model_url,model_service=model,request_owner=owner_id,request_owner_uid=before["owner_uid"],job_id=model_job,request_endpoint=owner,queue_threshold=1,max_age_seconds=20)
        sample_job=start(management.controllers,sample_id,dict(type="queue-activation",endpoint=sample,**configfile("sample",spec)))
        mod=PeerClient(sample,timeout=5)
        record("empty_queue",mod.get("/intent"))
        pool=concurrent.futures.ThreadPoolExecutor(1)
        pending=pool.submit(generate,"ride-v01-g2-queued")
        wait(lambda:PeerClient(owner,timeout=2).get("/status")["waiting_requests"]>0,15)
        proposal=mod.get("/intent")
        action=proposal["intent"]
        record("proposal",proposal)
        try:readonly.post("/control/action",action)
        except ApiError as e:
            assert e.status==403
            record("observer_write_rejected",{"http":e.status})
        else:raise AssertionError("Observer could write")
        grant=dict(owner=owner_id,owner_uid=before["owner_uid"],instance=model,actor=sample_id,action="activate",parameters={"replica":model,"job_id":model_job,"endpoint":model_url},expected_state={"phase":"active"},max_lifetime_seconds=20)
        try:grants_by_actor([grant,dict(grant,actor="conflicting")])
        except ValueError as e:record("writer_conflict",str(e))
        else:raise AssertionError("Competing grant accepted")
        state=StateClient(PeerClient(owner,token=writer.read_text(),timeout=5))
        result=apply(grants_by_actor([grant])[sample_id],proposal,state)
        record("apply",result)
        assert result["status"]=="APPLIED"
        record("independent_readback",StateClient(readonly).observe_instance(model))
        pending.result(timeout=90)
        duplicate=apply(grant,proposal,state)
        assert duplicate["receipt"]==result["receipt"]
        record("duplicate",duplicate)
        # Exact module, configuration path, and identity must agree before controlled failure injection.
        from queue_budget_mod import Adapter
        assert mod.get("/identity")["id"]==sample_id
        pids=[]
        for entry in Path("/proc").glob("[0-9]*"):
            try:argv=(entry/"cmdline").read_bytes().decode().split("\0")
            except (OSError,UnicodeError):continue
            if argv[1:5]==["-m",Adapter.module,"--configuration",str(run/"sample.json")]:pids.append(int(entry.name))
        assert len(pids)==1,pids
        os.kill(pids[0],signal.SIGKILL)
        wait(lambda:api.get_job_status(sample_job).is_terminal(),40)
        record("mod_crash",{"status":api.get_job_status(sample_job),"job":sample_job})
        generate("ride-v01-g2-after-crash")
    finally:
        for client,name,job in reversed(held):
            if not api.get_job_status(job).is_terminal():client.stop(name,expected_job_id=job)
            wait(lambda:api.get_job_status(job).is_terminal(),80)
            record("terminal",{"name":name,"job":job,"status":api.get_job_status(job)})
