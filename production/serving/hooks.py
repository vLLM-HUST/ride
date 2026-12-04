"""Scoped test operator. Only run inside the disposable acceptance cluster."""
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit

from measure import check, digest


def wait_until(read, seconds=300):
    end=time.monotonic()+seconds
    while True:
        value=read()
        if value:return value
        if time.monotonic()>=end:raise TimeoutError("Operational recovery window expired")
        time.sleep(.5)


class Operator:
    def __init__(self,cfg,folder):
        import ray
        import httpx
        from ride.sdk import PeerClient, RideClient, StateClient
        from ride.sdk.serve_capacity import ServeCapacity
        from instance_controller.serve_actor import writer_name
        from ride_serve_kv import name as kv_name, NAMESPACE

        self.cfg=cfg;self.folder=folder;self.ray=ray
        check(cfg["dedicated_fault_injection"] is True and cfg["exclusive_cache_target"] is True,"operator needs an exclusive disposable test allocation")
        check(cfg["traffic_model"]!=cfg["kv_model"] and cfg["traffic_deployment"]!=cfg["kv_deployment"],"traffic and cache targets must be distinct")
        self.http=httpx.Client(timeout=None,trust_env=False,follow_redirects=False)
        token=os.environ.get("RAY_AUTH_TOKEN")
        management_token=Path(cfg["management_token_file"]).read_text().strip()
        check(bool(management_token),"runtime management credential required")
        self.control=RideClient(cfg["runtime"],token=management_token,timeout=10)
        self.writers={role:Path(path).read_text().strip() for role,path in cfg["writer_token_files"].items()}
        check(set(self.writers)=={"request","instance","kv"} and len(set(self.writers.values())|{management_token})==4
              and all(len(token)>=32 for token in self.writers.values()),"Mod and management writer credentials must be separate")
        self.peer=PeerClient(cfg["request_endpoint"],token=self.writers["request"],timeout=10)
        self.state=StateClient(self.peer)
        check(set(cfg["controller_jobs"])=={"request","instance","kv"},"all three official Mods required")
        self.kjob=cfg["controller_jobs"]["kv"]["job_id"]
        ray.init(address=cfg["ray_address"],ignore_reinit_error=True,logging_level="ERROR")
        from mixed_target import assert_profile,live_ray
        assert_profile(cfg.get("mixed_target"))
        live_ray(ray,cfg["gcs"],cfg.get("mixed_target"))
        from model_deployments import discover
        keys=discover(cfg["dashboard"],token,cfg["application"],cfg["model_endpoint"],[cfg["traffic_model"],cfg["kv_model"]])
        check(keys=={cfg["traffic_model"]:cfg["traffic_deployment"],cfg["kv_model"]:cfg["kv_deployment"]},"model/deployment binding differs")
        self.capacity=ServeCapacity(cfg["dashboard"],cfg["application"],cfg["traffic_deployment"],token=token)
        self.kv_capacity=ServeCapacity(cfg["dashboard"],cfg["application"],cfg["kv_deployment"],token=token)
        actual,dep=ServeCapacity.discover(cfg["dashboard"],urlsplit(cfg["model_endpoint"]).path,deployment=cfg["traffic_deployment"],token=token)
        check((actual,dep)==(cfg["application"],cfg["traffic_deployment"]),"route points to another application")
        self.ins=ray.get_actor(writer_name(actual,dep),namespace="ride-instance-mods")
        self.kv_name=kv_name(dict(application=actual,deployment=cfg["kv_deployment"]))
        self.kv_ns=NAMESPACE
        self.kv=ray.get_actor(self.kv_name,namespace=self.kv_ns)
        kv_spec=cfg["controller_jobs"]["kv"]["spec"]
        check(digest(Path(kv_spec["configuration"]))==kv_spec["configuration_sha256"],"KV Mod binding digest mismatch")
        kv_config=json.loads(Path(kv_spec["configuration"]).read_text())
        check(kv_config.get("guarded_model") is True and kv_config.get("kv_action")=="reset_prefix_cache"
              and kv_config.get("deployment")==cfg["kv_deployment"] and kv_config.get("application")==actual,
              "mixed-load reset requires the release guarded model configuration")
        self.mutations=folder/"effects.jsonl"
        self.assert_binding()

    def assert_binding(self):
        c=self.cfg
        runtime=self.control.status()
        check(runtime["workspace"]==c["workspace"] and runtime["run_id"]==c["runtime_id"],"Runtime identity changed")
        model=self.control.models.describe(c["model_resource"])
        check(model["job_id"]==c["model_job"] and model["ready"] and model["endpoint"]==c["model_endpoint"],"model identity changed")
        for role,spec in c["controller_jobs"].items():
            actual=self.control.controllers.describe(spec["id"])
            expected=self.kjob if role=="kv" else spec["job_id"]
            check(actual["job_id"]==expected and actual["ready"] and actual["type"]==spec["type"],"Controller job changed")
            if role=="request":check(actual["endpoint"]==c["request_endpoint"],"wrong request endpoint")
        check(self.capacity.observe()["deployed_at"]==c["epoch"]==self.kv_capacity.observe()["deployed_at"],"application redeployed")
        from mixed_target import live_ray
        live_ray(self.ray,c["gcs"],c.get("mixed_target"))

    def actor_action(self,actor,action,params,key):
        from ride.sdk import make_action
        snap=self.ray.get(actor.observe.remote())
        c=self.cfg
        expected="kv" if action=="reset_prefix_cache" else "instance"
        grant=c["controller_jobs"][expected]
        check(snap["owner_id"]==grant["id"] and snap["owner_uid"]==grant["configuration_sha256"],"actor owner changed")
        intent=make_action(snap,action,params,operation_id=c["operation_prefix"]+"-"+key,actor_id=c["writer"])
        # Probe cross-Mod authorization against the exact same intended operation.
        wrong=self.writers["instance" if expected=="kv" else "kv"]
        try:
            self.ray.get(actor.apply.remote(intent,wrong))
        except Exception as error:
            cause=error.as_instanceof_cause() if hasattr(error,"as_instanceof_cause") else error
            if not isinstance(cause,PermissionError):raise
        else:raise ValueError("cross-Mod credential was accepted")
        check(self.ray.get(actor.observe.remote())["resource_version"]==snap["resource_version"],"denied operation changed version")
        receipt=self.ray.get(actor.apply.remote(intent,self.writers[expected]))
        if expected=="kv":
            self.reset_intent,self.reset_receipt=intent,receipt
        check(receipt==self.ray.get(actor.apply.remote(intent,self.writers[expected])),"replay changed result")
        return receipt

    def release(self):
        from ride.sdk import make_action
        c=self.cfg
        wait_until(lambda:self.peer.get("/status")["waiting_requests"]>0,30)
        target=c["model_resource"]
        before=self.state.observe_instance(target)
        check(before["state"]["phase"]=="inactive","fixture must start with pending traffic")
        intent=make_action(before,"activate",dict(replica=target,job_id=c["model_job"],endpoint=c["model_endpoint"]),
                           operation_id=c["operation_prefix"]+"-activate",actor_id=c["writer"])
        from ride.sdk import PeerClient,StateClient
        from ride.sdk.client import ApiError
        try:
            StateClient(PeerClient(c["request_endpoint"],token=self.writers["kv"],timeout=5)).apply(intent)
        except ApiError as error:
            if error.status!=403:raise
        else:raise ValueError("KV writer could mutate request state")
        check(self.state.observe_instance(target)["resource_version"]==before["resource_version"],"denied request changed state")
        receipt=self.state.apply(intent); after=self.state.observe_instance(target)
        check(after["state"]["phase"]=="active" and self.state.apply(intent)==receipt,"release not observed")
        return {"before":before,"receipt":receipt,"after":after}

    def scale(self,up):
        target=2 if up else 1
        before=self.capacity.observe()
        check(before["ready"]==before["target"]==(1 if up else 2),"unexpected initial capacity")
        receipt=self.actor_action(self.ins,"set_capacity",{"target":target},"capacity-"+str(target))
        def reached():
            state=self.capacity.observe()
            return state if state["ready"]==state["target"]==len(state["replicas"])==target else None
        after=wait_until(reached)
        return {"before":before,"receipt":receipt,"after":after}

    def prefix(self):
        c=self.cfg
        body=dict(model=c["kv_model"],messages=[{"role":"user","content":("copper river forest "*110)+c["operation_prefix"]}],
                  temperature=0,max_tokens=4)
        from ray import serve
        target=self.kv_capacity.observe()
        check(target["ready"]==target["target"]==len(target["replicas"])==1,"cache counter requires one stable replica")
        replica=target["replicas"][0]["replica_id"]
        handle=serve.get_deployment_handle(c["kv_deployment"],app_name=c["application"])
        def counters():
            row=handle.prefix_cache_counters.remote(replica).result(timeout_s=10)
            check(row["replica_id"]==replica,"wrong metric replica identity")
            return row
        before=counters()
        start=time.time()
        res=self.http.post(c["model_endpoint"]+"/v1/chat/completions",json=body)
        res.raise_for_status()
        answer=res.json();usage=answer["usage"]
        check(answer["model"]==c["kv_model"] and usage["completion_tokens"]>0,"wrong cache probe identity")
        end=time.time()
        def changed():
            row=counters()
            return row if row["queries"]>before["queries"] else None
        after=wait_until(changed,35)
        hits=after["hits"]-before["hits"]
        check(0<=hits<=after["queries"]-before["queries"],"invalid engine counter delta")
        return dict(start=start,end=end,usage=usage,hits=hits,before=before,after=after)

    def reset(self):
        before=self.kv_capacity.observe()
        check(before["target"]==before["ready"]==len(before["replicas"])==1,"cache target not isolated")
        self.prefix();warm=self.prefix()
        check(warm["hits"]>=128,"failed warm prefix control")
        start=time.time()
        receipt=self.actor_action(self.kv,"reset_prefix_cache",{},"cache-reset")
        elapsed=time.time()-start
        cold=self.prefix();rewarm=self.prefix()
        after=self.kv_capacity.observe()
        check(before["replicas"]==after["replicas"] and cold["hits"] < warm["hits"]/4 and rewarm["hits"]>=128,"no stable warm-cold-warm engine evidence")
        return dict(before=before,receipt=receipt,after=after,samples=[warm,cold,rewarm],action_seconds=elapsed)

    def restart(self, observe_failure=None):
        c=self.cfg;grant=c["controller_jobs"]["kv"]
        snap=self.ray.get(self.kv.observe.remote())
        check(snap["owner_uid"]==grant["configuration_sha256"] and snap["owner_id"]==grant["id"],"fault target does not match owned KV Mod")
        spec=grant["spec"]
        check(spec["id"]==grant["id"] and spec["type"]==grant["type"] and spec["executor"]=="ray"
              and spec["configuration_sha256"]==grant["configuration_sha256"]==digest(Path(spec["configuration"])),
              "replacement Job spec digest mismatch")
        old=self.kjob
        self.ray.kill(self.kv,no_restart=True)
        def failed():
            row=self.control.controllers.describe(grant["id"])
            return row if row["job_id"]==old and row["job_status"]=="FAILED" else None
        exited=wait_until(failed,90)
        if observe_failure is not None:
            observe_failure(exited)
        new=self.control.controllers.start(grant["id"],spec,expected_job_id=old,operation_id=c["operation_prefix"]+"-restart-kv")
        self.kjob=new["job_id"]
        from measure import write
        write(Path(spec["configuration"]).parent/"kv-restarted-job.json",dict(job_id=self.kjob,previous=old))
        check(self.kjob!=old,"no new controller Job")
        def live():
            row=self.control.controllers.describe(grant["id"])
            return row if row["job_id"]==self.kjob and row["ready"] else None
        ready=wait_until(live,120)
        self.kv=self.ray.get_actor(self.kv_name,namespace=self.kv_ns)
        restored=self.ray.get(self.kv.observe.remote())
        check(restored["state"]==snap["state"] and restored["owner_uid"]==snap["owner_uid"],"journal binding or state lost")
        replay=self.ray.get(self.kv.apply.remote(self.reset_intent,self.writers["kv"]))
        check(replay==self.reset_receipt and self.ray.get(self.kv.observe.remote())["resource_version"]==restored["resource_version"],
              "duplicate command applied after restart")
        return dict(before=snap,exited=exited,restarted=ready,after=restored,replayed=replay)

    def replace(self):
        from ray.util.state import get_actor
        old=self.capacity.observe()
        check(old["ready"]==old["target"]==len(old["replicas"])==2,"replica fault requires spare live capacity")
        replica=sorted(old["replicas"],key=lambda r:r["replica_id"])[0]
        row=get_actor(replica["actor_id"])
        check(row and row.state=="ALIVE" and row.ray_namespace=="serve" and row.node_id==replica["node_id"] and row.name,"not a named live Serve replica")
        handle=self.ray.get_actor(row.name,namespace=row.ray_namespace)
        check(handle._actor_id.hex()==replica["actor_id"],"named handle changed before fault injection")
        # Only the verified actor targeted by this exact deployment is terminated.
        self.ray.kill(handle,no_restart=True)
        def recovered():
            state=self.capacity.observe()
            ids={r["actor_id"] for r in state["replicas"] if r["state"]=="RUNNING"}
            return state if state["deployed_at"]==old["deployed_at"] and len(ids)==2 and replica["actor_id"] not in ids else None
        after=wait_until(recovered)
        return dict(before=old,killed_actor_id=replica["actor_id"],after=after)

    def apply(self,operation):
        actions={"request.hold_and_release":self.release,"capacity.up":lambda:self.scale(True),"capacity.down":lambda:self.scale(False),
                 "kv.reset":self.reset,"mod.restart":self.restart,"replica.replace":self.replace}
        start=time.time()
        try:
            self.assert_binding()
            target=self.cfg.get("mixed_target")
            if target:
                from mixed_target import capacity_readback,check_capacity_effect
                def resources():
                    return capacity_readback(self.ray,target,self.capacity.observe(),self.kv_capacity.observe())
                before=resources()
            effect=actions[operation]()
            if target:
                def settled():
                    try:return resources()
                    except ValueError:return None
                effect.update(npu_before=before,npu_after=wait_until(settled,60))
                check_capacity_effect(operation,effect,target)
            record=dict(operation=operation,start=start,effect=effect,end=time.time())
        except Exception as error:
            record=dict(operation=operation,start=start,end=time.time(),error=type(error).__name__+": "+str(error)[:200])
            raise
        finally:
            with self.mutations.open("a") as stream:
                stream.write(json.dumps(record)+"\n");stream.flush()
