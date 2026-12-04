"""Inspect one workspace application. Exits 2 when observations warrant attention."""
import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

from ride.sdk import PeerClient


def select(row, fields):
    return {k: row[k] for k in fields.split() if k in row}


def snapshot(config, now=time.time, peer=PeerClient):
    alerts = []
    result = {"schema":"ride.operations/v1","application":config["application"],"workspace":config["workspace"]}
    def read(label, key, route):
        try:
            client_spec = config[key]
            token = Path(client_spec["token_file"]).read_text().strip() if "token_file" in client_spec else None
            return peer(client_spec["endpoint"],token=token,timeout=5).get(route)
        except (OSError, KeyError, ValueError, RuntimeError) as exc:
            alerts.append({"alert":"telemetry_unavailable","resource":label,"exception":type(exc).__name__})
            return {}
    def alert(reason, resource):
        alerts.append({"alert":reason,"resource":resource})
    name = config["application"]
    runtime = read("runtime","management","/api/v1/status")
    if runtime.get("workspace") != config["workspace"]:
        alert("workspace_identity_missing_or_changed","runtime")
        runtime = {}
    result["run_id"] = runtime.get("run_id")
    try:
        age = now() - datetime.fromisoformat(runtime["observed_at"]).timestamp()
        if not -5 <= age <= 90:
            alert("stale_observation","runtime")
    except (ValueError, TypeError, KeyError):
        alert("missing_timestamp","runtime")
    result["jobs"] = []
    for kind in ("controllers","model_services"):
        wanted = set(config[kind])
        items = {r["id"]:r for r in runtime.get(kind,[]) if r.get("id") in wanted}
        for identifier in sorted(wanted):
            row = items.get(identifier,{})
            result["jobs"].append(dict(kind=kind,id=identifier,**select(row,"job_id job_status type ready")))
            if not row.get("job_id") or row.get("job_status")!="RUNNING" or row.get("ready") is not True:
                alert("job_unready",identifier)
    owned = set(config["controllers"]) | set(config["model_services"])
    result["operations"] = [select(r,"at action target") for r in runtime.get("operations",[])
                            if str(r.get("target","")).removeprefix("model-service/") in owned]
    app = read("serve","dashboard","/api/serve/applications/").get("applications",{}).get(name,{})
    if app.get("status")!="RUNNING":
        alert("application_unavailable",name)
    result["deployments"] = {}
    for dep in config["deployments"]:
        row=app.get("deployments",{}).get(dep,{})
        replicas=[select(r,"replica_id state node_id node_ip actor_id pid") for r in row.get("replicas",[])]
        target=row.get("target_num_replicas")
        ready=sum(r.get("state")=="RUNNING" for r in replicas)
        result["deployments"][dep]=dict(target=target,ready=ready,replicas=replicas)
        if not isinstance(target,int) or target<1 or target!=ready or row.get("status")!="HEALTHY":
            alert("deployment_capacity_unhealthy",dep)
    if config.get("inspect_resources"):
        node_ids={r["node_id"] for deployment in result["deployments"].values() for r in deployment["replicas"] if r.get("node_id")}
        payload=read("ray_node_resources","dashboard","/api/v0/nodes?detail=1")
        rows=payload.get("data",{}).get("result",{}).get("result",[])
        bound=[r for r in rows if r.get("node_id") in node_ids and r.get("state")=="ALIVE"]
        result["resources"]=[dict(node_id=r["node_id"],node_ip=r["node_ip"],
                                  capacity={k:v for k,v in r["resources_total"].items()
                                            if k in {"NPU","GPU","TPU","HPU"} or k.startswith("accelerator_type:")})
                             for r in bound]
        if {r["node_id"] for r in bound}!=node_ids or any(not r["capacity"] for r in result["resources"]):
            alert("accelerator_identity_unavailable",name)
    if "request" in config:
        state=read("programs","request","/status")
        result["programs"]=select(state,"active_programs active_requests waiting_requests unknown_requests")
        if len(result["programs"])!=4 or state.get("unknown_requests"):
            alert("program_state_unknown","request")
        if config.get("inspect_program_ids"):
            catalog=read("program_catalog","request","/programs")
            # Upstream can supply prompts and profiles through other fields. Export only identifiers and lifecycle state.
            if not isinstance(catalog,dict) or any(not isinstance(v,dict) or "status" not in v or "state" not in v
                                                   for v in catalog.values()):
                alert("program_catalog_invalid","request")
            else:
                result["program_objects"]=[dict(program_id=key,**select(value,"status state step_count")) for key,value in sorted(catalog.items())]
        receipts=[]
        for operation in config.get("action_ids",[]):
            row=read(operation,"request","/control/actions/"+quote(operation,safe=""))
            receipts.append(select(row,"operation_id actor_id owner_id resource_version action recorded_at"))
            if row.get("operation_id")!=operation:
                alert("action_not_observed",operation)
        result["request_actions"]=receipts
    result.update(sampled_at=now(),alerts=alerts)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config",type=Path)
    parser.add_argument("--interval",type=float,default=0,help="seconds between JSONL snapshots; 0 runs once")
    args=parser.parse_args()
    if args.interval<0:parser.error("nonnegative interval required")
    config=json.loads(args.config.read_text())
    previous=set()
    while True:
        sample=snapshot(config)
        active={(a["alert"],a["resource"]) for a in sample["alerts"]}
        sample["cleared"]=[{"alert":k,"resource":v} for k,v in sorted(previous-active)]
        print(json.dumps(sample),flush=True)
        if not args.interval:return 2 if active else 0
        previous=active
        time.sleep(args.interval)


if __name__=="__main__":
    sys.exit(main())
