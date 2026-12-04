"""Recompute a real upgrade, rollback, client and targeted-uninstall campaign from original receipts."""
import argparse
import hashlib
import json
from pathlib import Path


HERE=Path(__file__).resolve().parent


def load(path):
    return json.loads(path.read_bytes())


def require(value, reason):
    if not value:
        raise ValueError(reason)


def inspect(state, evidence):
    lock=HERE/"artifacts6.json"
    versions=load(lock)["versions"]
    models=load(HERE.parent/"control/dual-artifacts.json")
    owner=load(state/"owner.json")
    require(owner["lock"]==hashlib.sha256(lock.read_bytes()).hexdigest(),"wrong artifact lock")
    digests={}
    def read(path):
        raw=path.read_bytes()
        digests[str(path.relative_to(state) if path.is_relative_to(state) else path.relative_to(evidence))]=hashlib.sha256(raw).hexdigest()
        return json.loads(raw)
    stages={}
    seen=set()
    for stage,version in (("baseline","baseline"),("upgrade","candidate"),("rollback","baseline"),("service","candidate")):
        def receipt(name):
            doc=read(state/(stage+"."+name+".json"))
            require(doc["git"]==versions[version]["commit"] and doc["command"],"unlocked stage or missing command")
            return doc["result"]
        for phase in ("vacant","released"):
            cluster=receipt(phase)
            require(cluster["run"]==owner["run"] and len(cluster["nodes"])==cluster["available_npu"]==4 and
                    cluster["applications"]=={} and cluster["submitted_jobs"]==[],stage+" left RIDE work in the private cluster")
        manager=receipt("manager")
        before=receipt("mods-off")
        require(manager["runtime"]==before["runtime"] and manager["management_job"]==before["management_job"] and
                manager["unauthorized_write"]==403 and not manager["managed_models"],"unclean manager")
        require([c["job_id"] for c in before["registered"]["controllers"] if c["job_status"]=="STOPPED" and not c["ready"]]==[manager["observer_job"]]
                and len(before["registered"]["controllers"])==1,"active or foreign default Mod")
        if version=="candidate":
            require(manager["installed_wheels"]==versions[version]["wheels"] and
                    receipt("request-overlay")["wheel"] in manager["installed_wheels"].values(),"candidate plugin bytes differ")
        pre=receipt("preflight")
        require({w["node"] for w in pre["workers"]}==set(cluster["nodes"]) and len(pre["workers"])==4,"invalid model worker coverage")
        for w in pre["workers"]:
            require({m:{k:f["sha256"] for k,f in record["files"].items()} for m,record in w["models"].items()}==models,
                    "model assets differ from lock")
        deploy=receipt("deploy");live=receipt("live")
        require(not live["active_mods"] and live["job"]==deploy["job_id"] and live["endpoint"]==deploy["endpoint"] and
                set(live["models"])==set(models) and live["available_npu"]==2,"default model identity or capacity differs")
        calls=[]
        for m,row in live["models"].items():
            require(len(row["responses"])==2 and {c["stream"] for c in row["responses"]}=={False,True},"missing real stream mode")
            for c in row["responses"]:
                require(c["text"] and c["usage"]["completion_tokens"]>0 and c["id"] not in seen,"duplicate or empty generation")
                seen.add(c["id"]);calls.append(dict(model=m,id=c["id"],stream=c["stream"],generated=c["usage"]["completion_tokens"]))
        stop_model=receipt("remove-model");stop_manager=receipt("remove-manager")
        require(stop_model["stopped_job"]==live["job"] and stop_model["application_absent"]==live["application"] and
                stop_model["available_npu"]==4 and stop_manager["job"]==manager["management_job"] and
                stop_manager["management_status"]==stop_manager["observer_status"]=="STOPPED","wrong removal owner")
        stages[stage]=dict(source=versions[version]["commit"],manager=manager["management_job"],runtime=manager["runtime"],
            model_job=live["job"],application=live["application"],endpoint=live["endpoint"],responses=calls)
    require(all(len({s[key] for s in stages.values()})==4 for key in ("manager","runtime","model_job","application")),"stale stage identity")
    status=read(evidence/"release-status.json")
    require(status["job"]==stages["service"]["model_job"] and status["application"]==stages["service"]["application"] and
            not status["active_mods"] and set(status["models"])==set(models),"independent status read after command returned failed")
    # The Coder process independently contacts the published route after the release command returns.
    client=read(evidence/"coder-client.json"); service=stages["service"]
    require(client["model_job"]==service["model_job"] and client["application"]==service["application"] and
            client["wheel_lock"]==owner["lock"] and set(client["responses"])==set(models),"Coder client scope differs")
    for m,record in client["responses"].items():
        row=read(evidence/"external-client"/(m+".json"))
        require(row["response"]["id"]==record["completion_id"] and row["response"]["model"]==m and
                row["response"]["choices"][0]["message"]["content"] and row["response"]["usage"]==record["usage"] and
                record["usage"]["completion_tokens"]>0 and row["request_id"]==record["client_id"],"actual external generation missing")
    require(read(evidence/"workspace-before-stop.json")==read(evidence/"workspace-after-stop.json"),"enclosing workspace or outer Ray Job changed")
    def slots(slug):
        raw=read(evidence/("devices-"+slug+"-release.json"))
        require(raw["private_run"]==owner["run"] and raw["idle"] and all(not r["processes"] for r in raw["devices"]),"owned accelerators busy")
        return sorted((s["host"],s["pci"],s["pod_uid"]) for s in raw["devices"])
    before=slots("before"); after=slots("after")
    require(len(before)==4 and before==after,"four devices not returned")
    return dict(campaign=owner["campaign"],lock=owner["lock"],generation=owner["run"],stages=stages,physical_devices=after,
                client=client["responses"],raw_sha256=digests)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("state",type=Path);p.add_argument("evidence",type=Path);args=p.parse_args()
    print(json.dumps(inspect(args.state,args.evidence),indent=2))
