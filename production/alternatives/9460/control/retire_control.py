"""Reconcile registered resources before stopping an exact RIDE Runtime."""
import json
import re
from pathlib import Path

TERMINAL = {"FAILED", "SUCCEEDED", "STOPPED"}


def study_receipts(scope, status):
    """Index terminal experiment receipts owned by this exact generation and management Runtime."""
    import hashlib
    def read(path):
        return json.loads(path.read_bytes())
    def released(path):
        if not path.is_file():return False
        rows=read(path)
        return len(rows)==4 and len({(r["host"],r["pci"]) for r in rows})==4 and all(not r["processes"] for r in rows)
    generation=scope.parent.name
    base=scope.parents[2]
    owned={"model_services":set(),"controllers":set()}
    for candidate in (base/"p6-candidates").glob("*"):
        if not re.fullmatch("[a-f0-9]{64}",candidate.name) or candidate.is_symlink():continue
        for stamp in (candidate/generation).glob("p4-*/physical-after.json"):
            run=stamp.parent;prior=read(run/"owner.json")
            if (prior["private_run"],prior["runtime"],prior["workspace"],prior["candidate_sha256"])!=(
                generation,status["run_id"],status["workspace"],candidate.name) or not released(stamp):continue
            model=read(run/"model-job.json")
            if model["service"]!=read(run/"model.json")["id"]:continue
            owned["model_services"].add((model["service"],model["job"]))
            if (run/"instance-job.json").is_file():
                c=read(run/"instance-job.json")
                if c["id"]==model["service"]+"-instance":owned["controllers"].add((c["id"],c["job"]))
        campaign=candidate/"p6-study"/generation
        reclaimed_rooms=set()
        for receipt in campaign.glob("generations/prod-*/job-owner.json"):
            room=receipt.parent;owner=read(receipt)
            config=room/"config.json"
            if (owner["runtime"]!=status["run_id"] or not config.is_file() or
                hashlib.sha256(config.read_bytes()).hexdigest()!=owner["config"] or not released(room/"physical-after.json")):continue
            model=read(config)["id"];owned["model_services"].add((model,owner["job"]))
            reclaimed_rooms.add(room.name)
        for stage in (campaign/"study").glob("setup-*/owned.jsonl"):
            for line in stage.read_text().splitlines():
                row=json.loads(line)
                room,separator,_=row["id"].partition("-perf-")
                if separator and room in reclaimed_rooms and row["job_id"].startswith(
                        "ride-controller-admin-myc-ride-prod-260-"+status["run_id"]+"-"):
                    owned["controllers"].add((row["id"],row["job_id"]))
    for f in (base/"mixed-study"/generation).glob("*/study/native-writer/cleanup.json"):
        done=read(f);intent=read(f.parent/"intent.json");started=read(f.parent/"started.json")
        if (intent["runtime"]==status["run_id"] and done["retired_job"]==started["job"] and
                done["neighbor_model_job"]==intent["neighbor_model_job"] and intent["service"]==started["service"]
                and done["available_npu"]==2 and done["status"] in TERMINAL):
            owned["model_services"].add((started["service"],started["job"]))
    return owned


def reconciled(scope, status, dashboard_status, applications):
    additional=study_receipts(scope,status)
    receipts = []
    current = set(applications)
    def load(path):
        return json.loads(path.read_bytes())

    for row in status["model_services"]:
        service = row["id"]
        if (service,row["job_id"]) in additional["model_services"]:
            if any(app.get("route_prefix")=="/"+service for app in applications.values()):
                raise ValueError("Study model still serves its owned route")
            receipts.append(row)
            continue
        if not re.fullmatch(r"ride-v01-9460-dual(?:-qualification)?(?:-[a-z][a-z0-9]{0,15})?",service):
            raise ValueError("Unrecognized registered model")
        root = scope/service
        files = [root/"owner.json", *root.glob("attempts/*/owner.json")]
        matches = [load(f) for f in files if f.exists() and load(f)["job"] == row["job_id"]]
        if len(matches) != 1 or matches[0]["runtime"] != status["run_id"]:
            raise ValueError("Registered model missing its exact Runtime/Job receipt")
        if any(app.startswith(service+"-") and applications[app].get("route_prefix") == "/"+service for app in current):
            raise ValueError("Owned Serve application is still registered")
        receipts.append(row)

    for row in status["controllers"]:
        if row["id"] == "system-observer":
            continue
        identities = []
        for f in scope.glob("ride-v01-9460-dual*/mods/*/stopped.json"):
            r=load(f)
            if r["job_id"]==row["job_id"]:
                identities.append("qualification-"+r["role"])
        for f in scope.glob("p8/*/events.jsonl"):
            identity=load(f.parent/"spec.json")["id"]
            events=[json.loads(line) for line in f.read_text().splitlines()]
            if any(e.get("event")=="stop" and e.get("job")==row["job_id"] and e.get("terminal")=="STOPPED" for e in events):
                identities.append(identity)
        study=scope.parents[2]/"mixed-study"/scope.parent.name
        removed_paths = (f for layout in ("fixture","handoff/fixture","single-program/fixture","trace7/fixture","trace7r2/fixture")
                         for f in study.glob("*/study/"+layout+"/*-removed.json"))
        for f in removed_paths:
            fx=load(f.parent/"scope.json")
            removed=load(f)
            if (fx["runtime_id"]==status["run_id"] and fx["workspace"]==status["workspace"]
                    and removed["job_id"]==row["job_id"]):
                identities.append(removed["id"])
        if (row["id"],row["job_id"]) in additional["controllers"]:
            identities.append(row["id"])
        if identities != [row["id"]]:
            raise ValueError("Controller lacks its exact, scoped terminal receipt")
        receipts.append(row)

    for row in receipts:
        if row["job_status"] not in TERMINAL or dashboard_status(row["job_id"]) != row["job_status"]:
            raise ValueError("Resource has not reached the same terminal state on both control planes")
    return [{"id":r["id"], "job":r["job_id"], "status":r["job_status"]} for r in receipts]


def inspect_or_stop(expected_run, expected_management_job, action):
    if action not in ("status","stop"):raise ValueError("Unknown operation")
    import fcntl, importlib.util, re, shlex
    import requests
    from ride.sdk import RideClient
    root = Path("/workspace/home/ride-production-260")
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}", expected_run) or not re.fullmatch(r"ride-9460-control-[a-f0-9]{20}", expected_management_job):
        raise ValueError("Invalid generation or management Job")
    scope = root/"control-state"/expected_run/expected_management_job
    owner = json.loads((scope/"runtime-owner.json").read_bytes())
    if owner["job"] != expected_management_job or owner["run"] != expected_run:
        raise ValueError("Existing management owner mismatch")
    # The cluster lookup and SDK resolution use the same checks as the installed management Job.
    cfg = json.loads((root/"active.json").read_bytes())
    if cfg["run"] != expected_run or cfg["dashboard"]!="http://127.0.0.1:18675":
        raise ValueError("Private Ray generation changed")
    auth=Path(cfg["token_file"]).read_text().strip()
    with requests.Session() as http:
        http.trust_env=False
        def get(path):
            r=http.get(cfg["dashboard"]+path,headers={"Authorization":"Bearer "+auth},timeout=10);r.raise_for_status();return r.json()
        j=get("/api/jobs/"+expected_management_job)
        argv=shlex.split(j["entrypoint"])
        if (len(argv) not in (5,7) or argv[0]!=str(root/"venv/bin/python") or argv[2:5]!=["serve","--expected-run",expected_run] or
                len(argv)==7 and (argv[5]!="--release" or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}",argv[6]))):
            raise ValueError("Management entrypoint differs")
        source=Path(argv[1]).resolve()
        if (source.name!="manage.py" or source.parent.parent!=(root/"control/releases") or
                not re.fullmatch(r"[a-f0-9]{20}",source.parent.name)):
            raise ValueError("Unrecognized management release path")
        spec=importlib.util.spec_from_file_location("installed_management",source)
        management=importlib.util.module_from_spec(spec);spec.loader.exec_module(management)
        if len(argv)==7:management.RELEASE=argv[6]
        cfg,jobs=management.binding()
        if management.management_job(cfg)!=expected_management_job:
            raise ValueError("Management release byte identity drift")
        with (scope/"operator.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            end=scope/"stopped.json"
            if end.exists():
                previous=management.data(end)
                if previous["job"]!=expected_management_job or not jobs.get_job_status(expected_management_job).is_terminal():
                    raise ValueError("Management retirement mismatch")
                return previous
            sdk=RideClient(management.MGMT,token=management.token(scope/"management.token"),timeout=10)
            status=sdk.status()
            if status["run_id"]!=owner["runtime"] or status["workspace"]!=management.WORKSPACE:
                raise ValueError("Unrelated RIDE Runtime")
            apps=get(management.APPS)["applications"]
            if action=="status":
                return dict(runtime=owner["runtime"],management_job=expected_management_job,generation=expected_run,
                            registered={k:[{n:row.get(n) for n in ("id","job_id","job_status","ready")} for row in status[k]]
                                        for k in ("model_services","controllers")},
                            applications={n:row.get("status") for n,row in apps.items()})
            reconciled(scope,status,lambda i:get("/api/jobs/"+i)["status"],apps)
            obs=management.data(scope/"observer-owner.json")
            row=sdk.controllers.describe(management.NAME)
            if row["job_id"]!=obs["job_id"]:
                raise ValueError("Observer identity drift")
            if row["job_status"] not in TERMINAL:
                sdk.controllers.stop(management.NAME, expected_job_id=obs["job_id"])
            management.wait(lambda:jobs.get_job_status(obs["job_id"]).is_terminal())
            final=reconciled(scope,sdk.status(),lambda i:get("/api/jobs/"+i)["status"],get(management.APPS)["applications"])
            jobs.stop_job(expected_management_job)
            management.wait(lambda:jobs.get_job_status(expected_management_job).is_terminal())
            result=dict(job=expected_management_job,observer=obs["job_id"],management_status=jobs.get_job_status(expected_management_job).value,
                        observer_status=jobs.get_job_status(obs["job_id"]).value,terminal_resources=final)
            management.put(end,result)
            return result


if __name__=="__main__":
    import sys
    print(json.dumps(inspect_or_stop(*sys.argv[1:]),indent=2))
