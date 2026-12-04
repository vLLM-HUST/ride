"""Bind mixed-load measurements to a real accelerator allocation and the deployed tokenizer."""
import os
from pathlib import Path

from measure import check, digest, read, write

GPU="9455-a6000"
NPU="9460-ascend"
TRAFFIC="qwen-7b"
CACHE="qwen-0.5b"


def profile():
    selected=os.environ.get("RIDE_HARDWARE_PROFILE",GPU)
    check(selected in (GPU,NPU),"unknown mixed hardware profile")
    return selected


def model_sources(config):
    rows=config["args"]["llm_configs"]
    sources={r["model_loading_config"]["model_id"]:r["model_loading_config"]["model_source"] for r in rows}
    check(len(rows)==2 and set(sources)=={TRAFFIC,CACHE},"two distinct mixed model sources required")
    check(all(Path(p).is_absolute() for p in sources.values()),"mixed models require local absolute paths")
    return sources


def npu_model(config,scope):
    sources=model_sources(config)
    check(config["external_scaler_enabled"] is True,"independent scaling not enabled")
    for row in config["args"]["llm_configs"]:
        dc=row["deployment_config"]
        check(dc.get("num_replicas")==1 and dc.get("autoscaling_config") is None and
              dc["ray_actor_options"].get("resources")=={"NPU":1},"mixed target requires a fixed full NPU per replica")
        if row["model_loading_config"]["model_id"]==CACHE:
            key=Path(row["runtime_env"]["env_vars"]["RIDE_KV_RESET_TOKEN_FILE"])
            check(row.get("server_cls")=="ride_serve_kv.guarded_server.LLMServer" and row.get("log_engine_metrics") is False
                  and row.get("engine_kwargs",{}).get("disable_log_stats") is False
                  and key.is_file() and not key.is_symlink() and key.samefile(scope/"kv-writer.token"),"missing guarded engine capability")
    # Only tokenizer files are read here. All weights were verified at deployment time.
    lock=read(scope/"mixed-model-lock.json")
    seen={}
    for model,path in sources.items():
        required={"tokenizer.json","tokenizer_config.json","merges.txt","vocab.json","config.json"}
        check(required<=set(lock[model]),"tokenizer lock incomplete")
        folder=Path(path)
        candidates={p.name for p in folder.iterdir() if p.is_file() and
                    (p.name.startswith(("tokenizer","vocab.","merges.","chat_template")) or p.name in ("config.json","special_tokens_map.json","added_tokens.json"))}
        check(required<=candidates and candidates<=set(lock[model]),"unlocked tokenizer inputs")
        seen[model]={n:digest(folder/n) for n in sorted(candidates)}
        check(all(sha==lock[model][name] for name,sha in seen[model].items()),"tokenizer or config digest differs")
    return sources,seen


def live_ray(ray,gcs,hardware=None):
    check(ray.get_runtime_context().gcs_address==gcs,"mixed GCS identity changed")
    if profile()==GPU:
        check(hardware is None and ray.cluster_resources().get("GPU")==4,"wrong A6000 mixed cluster")
        return
    check(ray.__version__=="2.60.0" and ray.cluster_resources().get("NPU")==4,"four real NPUs required")
    nodes={n["NodeID"]:(n["NodeManagerAddress"],n["Resources"]) for n in ray.nodes() if n["Alive"]}
    check(len(nodes)==4 and all(r.get("NPU")==r.get("ride9460")==1 for _,r in nodes.values()),
          "unexpected nodes or missing exclusive 9460 owner resource")
    if hardware is not None:
        check({n:ip for n,(ip,_) in nodes.items()}==hardware["node_ips"],"live NPU membership changed")
        check(len(set(hardware["node_hosts"].values()))>=2,"cross-host NPU allocation required")


def prepare(ray,scope,root,ready,config,gcs,create):
    live_ray(ray,gcs)
    if profile()==GPU:
        return None
    from ascend import inventory,placement
    sources,tokenizers=npu_model(config,scope)
    devices=inventory(ray,scope,ready["application"])["npu_devices"]
    node_hosts=placement(scope,ready["application"],devices)
    att=read(scope/"npu-attestation.json")
    data=dict(hardware_profile=NPU,gcs=gcs,scope=scope.name,application=ready["application"],model_job=ready["job"],
              private_run=ready["private_run"],node_ips={r["node"]:r["ip"] for r in att["rows"]},
              node_hosts=node_hosts,physical_devices=devices,models=sources,tokenizers=tokenizers,
              model_config_sha256=digest(scope/"models.json"),model_lock_sha256=digest(scope/"mixed-model-lock.json"),
              physical_evidence_sha256=digest(scope/"npu-attestation.json"))
    live_ray(ray,gcs,data)
    target=root/"mixed-target.json"
    if create and not target.exists():write(target,data)
    check(read(target)==data,"mixed qualification target differs from calibrated release")
    return data


def assert_profile(binding):
    check((binding is not None)==(profile()==NPU),"mixed hardware profile differs from calibration")
    if binding is not None:check(binding.get("hardware_profile")==NPU,"unrecognized accelerator evidence")


def capacity_readback(ray,binding,traffic,cache):
    live_ray(ray,binding["gcs"],binding)
    replicas=[r for group in (traffic,cache) for r in group["replicas"] if r["state"]=="RUNNING"]
    check(all(g["ready"]==g["target"]==len(g["replicas"]) for g in (traffic,cache)),
          "Serve capacity is not stable")
    assignments={r["actor_id"]:r["node_id"] for r in replicas}
    check(len(assignments)==len(replicas)==len(set(assignments.values())) and
          set(assignments.values())<=set(binding["node_hosts"]),"cannot attribute full NPU per Ready actor")
    available=ray.available_resources().get("NPU",0)
    check(available==4-len(replicas),"unattributed or unreleased NPU reservation")
    return dict(total=4,available=available,actors=assignments,node_hosts=binding["node_hosts"])


def check_capacity_effect(operation,effect,binding):
    before=effect["npu_before"];after=effect["npu_after"]
    for point in (before,after):
        assigned=point["actors"]
        check(point["total"]==4 and point["available"]==4-len(assigned)
              and point["node_hosts"]==binding["node_hosts"] and set(assigned.values())<=set(binding["node_hosts"])
              and len(assigned)==len(set(assigned.values())),"invalid independent NPU readback")
    delta={"capacity.up":-1,"capacity.down":1}.get(operation,0)
    check(after["available"]-before["available"]==delta,"missing scheduled NPU allocation or release")
    if operation=="replica.replace":
        check(set(before["actors"])-set(after["actors"])=={effect["killed_actor_id"]} and
              len(set(after["actors"])-set(before["actors"]))==1,"hardware readback did not confirm replica replacement")
