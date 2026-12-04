"""Start or retire an isolated P6 application using either native Serve or the installed RIDE SDK."""
import argparse
import copy
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import sys
import time

from bridge import ARTIFACT,BASE,CANDIDATE,HERE,MGMT,NAME,STUDY,VARIANT, check, current, get, keep, object_hash, shape_generation, private, read, release_versions, sha


def arm_configuration(source, mode, operation, service="ride-v01-9460-p6"):
    check(mode in {"native", "capacity"} and re.fullmatch(r"[a-z0-9-]{1,36}",operation),"invalid mode or operation")
    grammar=source["args"]["llm_configs"]
    check(len(grammar)==1 and grammar[0]["model_loading_config"]["model_id"]==NAME,"one calibrated model required")
    model=dict(grammar[0])
    check(model["deployment_config"]["num_replicas"]==1 and not model["deployment_config"].get("autoscaling_config"),
          "expected fixed calibration geometry")
    cann=[i for i in os.environ.get("PYTHONPATH","").split(os.pathsep)
          if i.startswith("/usr/local/Ascend/") and ".." not in Path(i).parts]
    pythonpath=os.pathsep.join(dict.fromkeys([str(BASE/"source"),"/vllm-workspace/vllm",*cann]))
    env={"PYTHONPATH":pythonpath,"RAY_SERVE_VLLM023_COMPAT":"1",
         "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING":"0","HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1"}
    descriptor=read(CANDIDATE) if VARIANT else {}
    if descriptor.get("server_class"):
        check(model.get("server_cls")==descriptor["server_class"] and re.fullmatch("[a-z0-9-]{1,50}",service),
              "different geometry instrumentation or service")
        generation=read(BASE/"active.json")["run"]
        geometry=private(ARTIFACT/"geometry"/generation/service/operation)
        env.update(RIDE_KV_GEOMETRY_DIR=str(geometry),PYTHONPATH=str(ARTIFACT/"packages")+os.pathsep+pythonpath)
    runtime={"env_vars":env,"worker_process_setup_hook":"ray_serve_compat023.install"}
    model["runtime_env"]=runtime
    return dict(id=service,endpoint="http://127.0.0.1:18671/"+service,external_scaler_enabled=True,
                args=dict(llm_configs=[model],ingress_deployment_config={
                    "num_replicas":1,"autoscaling_config":None,"ray_actor_options":{"runtime_env":runtime}}))


def stable_model_configuration(requested, registered, witness):
    """Only the generation-local geometry directory may differ on an identical model."""
    corrected=copy.deepcopy(requested)
    source=registered["args"]
    target=corrected["args"]
    pairs=[(source["llm_configs"][0],target["llm_configs"][0]),
           (source["ingress_deployment_config"]["ray_actor_options"],
            target["ingress_deployment_config"]["ray_actor_options"])]
    for old,new in pairs:
        before=old["runtime_env"]["env_vars"]
        after=new["runtime_env"]["env_vars"]
        if "RIDE_KV_GEOMETRY_DIR" in before or "RIDE_KV_GEOMETRY_DIR" in after:
            check(before["RIDE_KV_GEOMETRY_DIR"]==str(witness) and
                  Path(after["RIDE_KV_GEOMETRY_DIR"]).parent==witness.parent,
                  "geometry belongs to a different campaign or service")
            after["RIDE_KV_GEOMETRY_DIR"]=str(witness)
    check(corrected==registered,"a frozen model or ingress property changed")
    return registered


def predecessor(status,service,campaign,runtime):
    rows=[m for m in status["model_services"] if m["id"]==service]
    if not rows:return None
    row,=rows
    check(row["job_status"] in ("STOPPED","FAILED","SUCCEEDED"),"stable model route still has an active manager")
    scopes=[p.parent for p in (campaign/"generations").glob("prod-*/job-owner.json")
            if read(p)["job"]==row["job_id"] and read(p)["runtime"]==runtime]
    check(len(scopes)==1 and (scopes[0]/"physical-after.json").exists() and
          not any(v["processes"] for v in read(scopes[0]/"physical-after.json")),
          "previous Job is not an independently reclaimed study generation")
    return row["job_id"]


def manager(active,token):
    from ride.sdk import RideClient
    rows=get(active["dashboard"]+"/api/jobs/",token)
    job,=[i for i in rows if (i.get("submission_id") or "").startswith("ride-9460-control-") and i["status"]=="RUNNING"]
    folder=BASE/"control-state"/active["run"]/job["submission_id"]
    key=folder/"management.token"
    check(not key.is_symlink() and key.is_file() and key.stat().st_mode&0o077==0,"unsafe Runtime credential")
    client=RideClient(MGMT,token=key.read_text().strip(),timeout=15)
    state=client.status()
    check(state["workspace"]=="admin/myc-ride-prod-260" and read(folder/"runtime-owner.json")["runtime"]==state["run_id"],
          "actual Runtime identity differs")
    return client,state,key


def action(args):
    from urllib.parse import quote
    active,token=current(args.expected_run)
    import ray
    from ray import serve
    from ray.job_submission import JobSubmissionClient
    from ride.serve_model import Adapter
    os.environ.pop("RAY_ADDRESS",None)
    jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    check(jobs.get_address().rstrip("/")==active["dashboard"],"wrong Jobs endpoint")
    ray.init(address=active["gcs"],ignore_reinit_error=True,logging_level="ERROR")
    check(ray.get_runtime_context().gcs_address==active["gcs"],"wrong GCS")
    campaign=STUDY/active["run"]
    check(re.fullmatch(r"prod-[a-f0-9]{16}",args.calibration_scope),"invalid calibration generation")
    baseline=campaign/"generations"/args.calibration_scope
    root=campaign/"study"
    check(sha(root/"binding.json")==args.expected_binding,"wrong calibration binding")
    reference=read(baseline/"models.json")
    model=reference["args"]["llm_configs"][0]
    bound=read(root/"binding.json")
    check(object_hash([model])==bound["configuration_sha256"],"model differs from original calibration")
    client,status,key=manager(active,token)
    check(status["run_id"]==args.expected_runtime,"wrong scope")
    config=arm_configuration(reference,args.mode,args.operation)
    service=config["id"]
    generation=shape_generation(active["run"],args.expected_runtime,args.mode,args.operation)
    scope=private(campaign/"generations"/generation)
    cfg=scope/"config.json"
    keep(cfg,config)
    tool=HERE/"native.py"
    env=dict(config["args"]["llm_configs"][0]["runtime_env"]["env_vars"])
    env.update(PATH=str(BASE/"venv/bin")+os.pathsep+os.environ["PATH"],RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1")
    spec=dict(id=service,type="ray-serve-llm",model=NAME,endpoint=config["endpoint"],executor="ray",num_cpus=0,
              configuration=str(cfg),configuration_sha256=sha(cfg),resources={"node:__internal_head__":.001},
              runtime_env={"env_vars":env})
    # The Runtime owns a stable model registration. Each new Serve Job still gets
    # its own generation and actor-bound geometry records in that registration.
    if args.mode=="capacity" and args.operation.startswith("window-"):
        preflight=campaign/"generations"/shape_generation(active["run"],args.expected_runtime,"capacity","request-preflight")
        original=preflight/"config.json"
        reg=read(key.parent/"runtime.json")["specs"]["model_services"][service]
        check(original.resolve()==original and reg["configuration"]==str(original)
              and sha(original)==reg["configuration_sha256"]==read(preflight/"job-owner.json")["config"]
              and read(preflight/"job-owner.json")["runtime"]==args.expected_runtime and
              not any(card["processes"] for card in read(preflight/"physical-after.json")),"unverified initial registration")
        witness=ARTIFACT/"geometry"/active["run"]/service/"request-preflight"
        config=stable_model_configuration(config,read(original),witness)
        spec["configuration"]=str(original)
        spec["configuration_sha256"]=sha(original)
        variables=spec["runtime_env"]["env_vars"]
        if "RIDE_KV_GEOMETRY_DIR" in variables: variables["RIDE_KV_GEOMETRY_DIR"]=str(witness)
        check(spec==reg,"registered model Job specification differs")
        keep(scope/"effective-registration.json",dict(configuration_sha256=sha(original),intended_sha256=sha(cfg),
              registration=str(original),runtime=args.expected_runtime,
              request_configuration=read(preflight/"job-owner.json")["job"]))
    Adapter.load(spec)
    native_id="ride-native-"+generation
    receipt=scope/"job-owner.json"

    intent=scope/"launch-intent.json"
    if intent.exists():
        lock=read(intent)
        native_source=Path(lock["native_source"])
        check(native_source.name=="native.py" and native_source.parent.parent==BASE/"p6-capsules"
              and sha(native_source)==sha(tool) and lock["config"]==sha(cfg),"different native qualification source")
    else:
        native_source=tool
    entry=shlex.join([str(BASE/"venv/bin/python"),"-u",str(native_source),str(cfg)])
    def observe_apps():
        return get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
    def active_models():
        return [r for r in client.status()["model_services"] if r["job_status"] in ("PENDING","RUNNING")]
    def owned_job():
        value=read(receipt)
        check(value["runtime"]==args.expected_runtime and value["config"]==sha(cfg),"different model owner")
        job=get(active["dashboard"]+"/api/jobs/"+quote(value["job"],safe=""),token)
        check(job["submission_id"]==value["job"],"different Jobs submission")
        if args.mode=="native":
            check(job["entrypoint"]==entry and job["submission_id"]==native_id,"wrong native Job")
        else:
            m=client.models.describe(service)
            check(m["job_id"]==job["submission_id"] and m["endpoint"]==config["endpoint"],"wrong RIDE model")
        return job
    def snapshot():
        job=owned_job()
        apps=observe_apps()
        application=service+"-"+job["job_id"]
        app=apps[application]
        check(set(apps)=={application} and app["route_prefix"]=="/"+service and
              app["status"]=="RUNNING" and app["external_scaler_enabled"] is True,"unexpected active application")
        catalog=get(config["endpoint"]+"/v1/models")
        check([m["id"] for m in catalog["data"]]==[NAME],"wrong model catalog")
        detail=dict(application=application,epoch=app["last_deployed_time_s"],job=job["submission_id"],
                    driver=job["job_id"],runtime=args.expected_runtime,scope=generation,mode=args.mode)
        keep(scope/"application-owner.json",detail)
        return detail
    def devices():
        from devices import physical
        return physical(ray,read(HERE/"npu-pods.json"),bound["npu_devices"])
    if args.action=="devices":
        return dict(action="devices",generation=active["run"],scope=generation,devices=devices())
    if args.action=="plan":
        return dict(action="plan",private_run=active["run"],scope=generation,mode=args.mode,service=service,
                    expected_runtime=args.expected_runtime,config_sha256=sha(cfg),model_sha256=object_hash([model]),
                    existing_applications=sorted(observe_apps()),available_npu=ray.available_resources().get("NPU",0),
                    intended_control="ray.serve.run" if args.mode=="native" else "RideClient.models.start",started=False)
    with (campaign/"operation.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if args.action=="start":
            if not receipt.exists():
                check(not any(c["job_status"] in ("RUNNING","PENDING") for c in status["controllers"]),"active Mods")
                if not intent.exists():
                    check(not observe_apps() and not active_models() and ray.available_resources().get("NPU")==4,
                          "four free devices and empty scoped ingress required")
                    before=devices()
                    check(not any(row["processes"] for row in before),"NPU driver still has running processes")
                    keep(scope/"physical-before.json",before)
                    previous=predecessor(status,service,campaign,args.expected_runtime) if args.mode=="capacity" else None
                    keep(intent,dict(native_source=str(tool),config=sha(cfg),expected_job=previous))
                else:
                    models=active_models()
                    check(all(m["id"]==service for m in models) and
                          all(a["route_prefix"]=="/"+service for a in observe_apps().values()),"foreign service after launch intent")
                serve.start(proxy_location="HeadOnly",http_options=dict(host="127.0.0.1",port=18671,request_timeout_s=-1))
                if args.mode=="native":
                    known=[j for j in jobs.list_jobs() if j.submission_id==native_id]
                    if known:check(len(known)==1 and known[0].entrypoint==entry,"native ID collision")
                    else:jobs.submit_job(submission_id=native_id,entrypoint=entry,entrypoint_num_cpus=0,
                                         entrypoint_resources=spec["resources"],runtime_env=spec["runtime_env"])
                    job_id=native_id
                else:
                    ack=client.models.start(service,spec,expected_job_id=read(intent)["expected_job"],
                                            operation_id=service+"-start-"+generation)
                    job_id=ack["job_id"]
                keep(receipt,dict(job=job_id,runtime=args.expected_runtime,config=sha(cfg)))
            return dict(action="start",scope=generation,**read(receipt))
        if args.action=="status":
            record=snapshot()
            check(release_versions()==read(baseline/"versions.json"),"candidate or image drift since calibration")
            check(read(HERE/"npu-pods.json")==read(baseline/"npu-pods.json"),"physical workspace changed since calibration")
            if VARIANT and read(CANDIDATE).get("server_class"):
                from proxy_mode import attest,attest_server
                proof=attest(active,token,0,record["application"])
                if not (scope/"proxy-readback.json").exists():keep(scope/"proxy-readback.json",proof)
                if not (scope/"server-class.json").exists():
                    keep(scope/"server-class.json",attest_server(active,token,record["application"],False))
            keep(scope/"ready.json",dict(run=generation,job=record["job"],models={NAME:NAME},
                 versions=read(baseline/"versions.json"),endpoint=config["endpoint"],management=MGMT,
                 application=record["application"],routing_env={"RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING":"0"},
                 request_geometry_dir=config["args"]["llm_configs"][0]["runtime_env"]["env_vars"].get("RIDE_KV_GEOMETRY_DIR"),
                 private_run=active["run"]))
            for name in ("models.json","versions.json","head.json","npu-pods.json"):
                keep(scope/name,read(baseline/name))
            dest=scope/"management.token"
            if not dest.exists():os.link(key,dest)
            check(os.path.samefile(key,dest),"wrong control credential readback")
            return record
        job=owned_job()
        actual=observe_apps()
        owner_file=scope/"application-owner.json"
        owner=read(owner_file) if owner_file.exists() else dict(application=service+"-"+str(job["job_id"]),driver=job["job_id"])
        app=actual.get(owner["application"])
        check(set(actual)<={owner["application"]} and job["job_id"]==owner["driver"] and
              (not app or ("epoch" not in owner and app["route_prefix"]=="/"+service) or app["last_deployed_time_s"]==owner["epoch"]),"wrong epoch for retirement")
        if job["status"] in ("PENDING","RUNNING"):
            if args.mode=="capacity":client.models.stop(service,expected_job_id=job["submission_id"])
            else:
                if app and "epoch" in owner:serve.delete(owner["application"])
                jobs.stop_job(job["submission_id"])
        deadline=time.monotonic()+300
        while time.monotonic()<deadline:
            status=jobs.get_job_status(job["submission_id"])
            if status.is_terminal() and not observe_apps() and ray.available_resources().get("NPU")==4:
                after=devices()
                if not any(row["processes"] for row in after):
                    previous=read(scope/"physical-before.json")
                    check([(r["uid"],r["host"],r["pci"]) for r in after]==[(r["uid"],r["host"],r["pci"]) for r in previous],
                          "physical accelerator changed during teardown")
                    if not (scope/"physical-after.json").exists():keep(scope/"physical-after.json",after)
                    return dict(action="stop",job=job["submission_id"],status=status.value,available_npu=4,
                                physical_devices=[(r["host"],r["pci"]) for r in after],driver_processes=0)
            time.sleep(1)
        raise RuntimeError("owned model removal or free NPU readback incomplete")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("plan","devices","start","status","stop"))
    parser.add_argument("--mode",choices=("native","capacity"),required=True)
    for name in ("operation","expected-run","expected-runtime","expected-binding","calibration-scope"):
        parser.add_argument("--"+name,required=True)
    os.umask(0o077)
    print(json.dumps(action(parser.parse_args()),sort_keys=True))
