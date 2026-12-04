"""Run a genuine native-autoscaled Qwen endpoint and enforce RIDE's single-writer validation."""
import argparse
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path

from hooks import wait_until
from measure import check,read,write


def build(source, study, private_roots):
    small,=[m for m in source["args"]["llm_configs"] if m["model_loading_config"]["model_id"]=="qwen-0.5b"]
    app=deepcopy(source);model=deepcopy(small)
    name="ride-v01-single-writer-"+study
    app.update(id=name,endpoint="http://127.0.0.1:18671/"+name,external_scaler_enabled=False)
    app.pop("autoscaling_policy",None)
    app["args"]["llm_configs"]=[model]
    model.pop("server_cls",None)
    options=model["deployment_config"]
    check(options.pop("num_replicas")==1 and not options.get("autoscaling_config") and
          options["ray_actor_options"]["resources"]=={"NPU":1},"unexpected model geometry")
    options.update(autoscaling_config=dict(min_replicas=1,max_replicas=2,initial_replicas=1,target_ongoing_requests=2,
                                         upscale_delay_s=120,downscale_delay_s=120))
    for key in list(model["runtime_env"].get("env_vars",{})):
        if key.startswith("RIDE_KV_"):del model["runtime_env"]["env_vars"][key]
    # Only allow the original workspace's immutable, already qualified model directory.
    weights=Path(model["model_loading_config"]["model_source"])
    check(weights.is_absolute() and weights.resolve() in {(root/"Qwen2.5-0.5B-Instruct").resolve() for root in private_roots},"model path outside owner workspace")
    return app


def chat(http,cfg):
    res=http.post(cfg["endpoint"]+"/v1/chat/completions",json={"model":"qwen-0.5b","messages":[{"role":"user","content":"Name a planet."}],
                          "max_tokens":16,"temperature":0},timeout=None)
    res.raise_for_status()
    body=res.json()
    check(body["id"] and body["choices"][0]["message"]["content"] and body["usage"]["completion_tokens"]>0,"bad true generation")
    return dict(id=body["id"],model=body["model"],output=body["choices"][0]["message"]["content"],usage=body["usage"])


def main():
    import ray
    import requests
    from ride.sdk import RideClient
    from ride.sdk.serve_capacity import ServeCapacity
    from ride.serve_model import Adapter
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("scope",type=Path);p.add_argument("output",type=Path)
    a=p.parse_args();scope=a.scope;out=a.output;out.mkdir(mode=0o700,exist_ok=False)
    ready=read(scope/"ready.json");source=read(scope/"models.json")
    check(ready["run"]==scope.name and ready["request_wheel_sha256"]=="a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0",
          "wrong release source")
    ray.init(address=read(scope/"head.json"),logging_level="ERROR")
    token=os.environ["RAY_AUTH_TOKEN"]; sdk=RideClient(ready["management"],token=(scope/"management.token").read_text().strip(),timeout=10)
    physical_roots=(Path("/workspace/home/ride-production-260/models"),Path("/data/shared_upload/myc-ride-prod-260-assets"))
    catalog=sdk.status()
    source_service,=[r for r in catalog["model_services"] if r["job_id"]==ready["job"] and r["ready"] and r["endpoint"]==ready["endpoint"]]
    check(not any(c["job_status"] in ("PENDING","RUNNING") for c in catalog["controllers"]),"other active controller")
    cfg=build(source,scope.name,physical_roots);newid=cfg["id"];cfg_file=out/"configuration.json";write(cfg_file,cfg)
    env=cfg["args"]["llm_configs"][0]["runtime_env"]["env_vars"]
    driver=dict(PATH="/workspace/home/ride-production-260/venv/bin:"+os.environ["PATH"],PYTHONPATH=env["PYTHONPATH"],RAY_SERVE_VLLM023_COMPAT="1",
                RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1")
    spec=dict(id=newid,type="ray-serve-llm",model="qwen-0.5b",endpoint=cfg["endpoint"],executor="ray",num_cpus=0,
              configuration=str(cfg_file),configuration_sha256=hashlib.sha256(cfg_file.read_bytes()).hexdigest(),resources={"node:__internal_head__":.001},
              runtime_env={"env_vars":driver})
    Adapter.load(spec)
    http=requests.Session();http.trust_env=False
    headers={"Authorization":"Bearer "+token}
    def apps():
        result=http.get(ready["dashboard"]+"/api/serve/applications/",headers=headers,timeout=6);result.raise_for_status()
        return result.json()["applications"]
    neighbor=ready["application"]
    check(set(apps())=={neighbor} and ray.available_resources().get("NPU")==2,"needs only our two-model neighbor and two idle cards")
    op=scope.name+"-native-writer-check";write(out/"intent.json",dict(operation=op,service=newid,neighbor=neighbor,neighbor_model_job=ready["job"],
                                            config_sha256=spec["configuration_sha256"],runtime=catalog["run_id"]))
    ack=sdk.models.start(newid,spec,expected_job_id=None,operation_id=op)
    job=ack["job_id"];write(out/"started.json",dict(job=job,service=newid))
    actual=None
    try:
        def model_ready():
            r=sdk.models.describe(newid)
            check(r["job_id"]==job and r["job_status"] not in ("FAILED","STOPPED","SUCCEEDED"),"model Job changed or failed")
            return r if r["ready"] else None
        wait_until(model_ready,660)
        actual,deployment=ServeCapacity.discover(ready["dashboard"],"/"+newid,token=token)
        def evidence():
            row=apps()[actual];detail=row["deployments"][deployment];opt=detail["deployment_config"]["autoscaling_config"]
            replicas=[{k:r[k] for k in ("replica_id","actor_id","node_id","pid","state")} for r in detail["replicas"]]
            check(row["external_scaler_enabled"] is False and opt["min_replicas"]==1 and opt["max_replicas"]==2 and
                  detail["target_num_replicas"]==len(replicas)==1 and replicas[0]["state"]=="RUNNING" and row["status"]=="RUNNING",
                  "live native autoscaler identity differs")
            return dict(application=actual,deployment=deployment,epoch=row["last_deployed_time_s"],native=opt,
                        external_writer=row["external_scaler_enabled"],replicas=replicas,target=detail["target_num_replicas"])
        before=evidence();write(out/"before.json",before);write(out/"before-chat.json",chat(http,cfg))
        try:ServeCapacity(ready["dashboard"],actual,deployment,token=token)
        except ValueError as error:
            check(str(error)=="Conflicting capacity writer","unrelated rejection")
            write(out/"rejected.json",dict(error=str(error),access="constructor GET only",model_job=job,application=actual))
        else:raise ValueError("RIDE accepted external control of a native autoscaler")
        after=evidence();write(out/"after.json",after);check(before==after,"model target or replica changed during rejection")
        write(out/"after-chat.json",chat(http,cfg))
    finally:
        row=sdk.models.describe(newid);check(row["job_id"]==job,"refusing to stop a replaced model")
        sdk.models.stop(newid,expected_job_id=job)
        def restored():
            open_apps=apps();current=sdk.models.describe(newid);other=sdk.models.describe(source_service["id"])
            if (set(open_apps)=={neighbor} and current["job_status"] in ("STOPPED","FAILED","SUCCEEDED")
                and current["job_id"]==job and other["job_id"]==ready["job"] and other["ready"] and ray.available_resources().get("NPU")==2):
                return dict(retired_job=job,status=current["job_status"],retired_application=actual,neighbor=neighbor,
                            neighbor_model_job=ready["job"],available_npu=2)
        write(out/"cleanup.json",wait_until(restored,300));http.close()


if __name__=="__main__":main()
