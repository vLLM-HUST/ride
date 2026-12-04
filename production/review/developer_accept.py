"""Independent SDK consumer, invoked in the same workspace network as management."""
import argparse
import hashlib
import json
import os
import secrets
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from ride.sdk import ApiError, PeerClient, RideClient, make_action, verify_action_result


def credential(path):
    return Path(path).read_text().strip() if path else None


def wait(read, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            result = read()
            if result:
                return result
        except ApiError as error:
            if error.status not in (404, 503):
                raise
        except (URLError, TimeoutError):
            pass
        time.sleep(.4)
    raise TimeoutError("Timed out verifying the requested lifecycle state")


def exercise(args):
    folder = Path(args.output).resolve()
    folder.mkdir(exist_ok=False, parents=True)
    from importlib.metadata import version
    packages = {name: version(name) for name in ("ray", "ride-control-plane", "ride-readiness-history-mod")}
    (folder / "versions.json").write_text(json.dumps({"packages":packages}, indent=2)+"\n")
    evidence = folder / "events.jsonl"
    api = RideClient(args.management, token=credential(args.manager_token_file), timeout=60)
    dashboard = PeerClient(args.dashboard, token=credential(args.dashboard_token_file), timeout=5)
    dev = PeerClient(args.endpoint, timeout=3)
    name = args.id
    if not re.fullmatch(r"review-[a-z0-9-]{2,64}", name):
        raise ValueError("Use a dedicated review- prefixed resource")
    def emit(kind, **items):
        with evidence.open("a") as stream:
            print(json.dumps({"event": kind, "utc": datetime.now(timezone.utc).isoformat(), **items}), file=stream)
    def inference():
        info = api.models.describe(args.model_service)
        if not info["ready"] or info["id"] != args.model_service:
            raise ValueError("Model is not Ready")
        if info.get("evidence_type")=="mock" and not args.software_fixture:
            raise ValueError("This release gate requires real inference")
        request_id = uuid4().hex
        body = {"model": args.model_id, "messages": [{"role": "user", "content": "Name one planet."}],
                "max_tokens": 16, "temperature": 0}
        request = Request(info["endpoint"].rstrip("/")+"/v1/chat/completions",
                          headers={"Content-Type": "application/json", "X-Request-ID": request_id},
                          data=json.dumps(body).encode())
        with urlopen(request, timeout=None) as response:
            data = json.load(response)
        if not data["choices"][0]["message"]["content"] or data["usage"]["completion_tokens"] < 1:
            raise ValueError("Missing completion")
        emit("chat", request_id=request_id, model=args.model_id, job=info["job_id"], response=data)
        return info["job_id"]
    try:
        api.controllers.describe(name)
    except ApiError as error:
        if error.status != 404:
            raise
    else:
        raise ValueError("Name already registered; use a fresh identity")
    model_job = inference()
    grant = secrets.token_urlsafe(48)
    credential_file = folder/"writer.token"
    with os.fdopen(os.open(credential_file, os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600), "w") as f:
        f.write(grant)
    writer = PeerClient(args.endpoint,token=grant,timeout=3)
    configuration = {"schema": "ride.controller/v1", "id": name, "role": "model-readiness-history",
                     "endpoint": args.endpoint, "ride_endpoint": args.management, "model_service": args.model_service,
                     "state_file": str(folder/"observed.sqlite"), "interval": .5,
                     "writer_id": name, "writer_token_file": str(credential_file)}
    if args.reader_token_file:
        configuration["reader_token_file"] = str(Path(args.reader_token_file).resolve())
    cfg = folder/"config.json"
    cfg.write_text(json.dumps(configuration, indent=2))
    spec = {"id": name, "type": "readiness-history", "executor": "ray", "endpoint": args.endpoint,
            "configuration": str(cfg), "configuration_sha256": hashlib.sha256(cfg.read_bytes()).hexdigest(),
            "resources": {"node:__internal_head__": .001}, "num_cpus": 0}
    plugin_path = getattr(args, "plugin_path", None)
    if plugin_path:
        from importlib.metadata import distribution
        installed = Path(distribution("ride-readiness-history-mod").locate_file("")).resolve()
        if installed != Path(plugin_path).resolve():
            raise ValueError("Child Job plugin directory differs from the verified installation")
        spec["runtime_env"] = {"env_vars": {"PYTHONPATH": str(installed)}}
    (folder/"spec.json").write_text(json.dumps(spec, indent=2))
    prior = None
    def entry(job):
        return dashboard.get("/api/jobs/"+job)
    def sample():
        row = dev.get("/status")
        return row if row["error"] is None and row["identity"] == [args.model_service, model_job, True] else None
    for i in range(2):
        op = uuid4().hex
        reply = api.controllers.start(name, spec, operation_id=op, expected_job_id=prior)
        job = reply["job_id"]
        try:
            if job == prior:
                raise AssertionError("Restart unexpectedly reused a Job")
            emit("registration", generation=i, action=op, reply=reply)
            ready = wait(lambda: (r if (r:=api.controllers.describe(name))["ready"] else None))
            live = entry(job)
            if live["status"] != "RUNNING" or live["submission_id"] != job or ready["job_id"] != job:
                raise AssertionError("Ray and RIDE must agree on the live Mod")
            obs = wait(sample)
            obs2 = wait(lambda: (r if (r:=sample()) and r["observations"] > obs["observations"] else None))
            if obs2["transitions"] != 1 or (prior and obs["observations"] <= previous_obs):
                raise AssertionError("Model transition lost or repeated")
            previous_obs = obs2["observations"]
            snapshot=dev.get("/state")
            if i==0:
                action=make_action(snapshot,"acknowledge",{"transition":1},operation_id=uuid4().hex,actor_id=name)
                try:
                    dev.post("/actions",action)
                except ApiError as error:
                    if error.status!=403:raise
                    rejected=error.status
                else:raise AssertionError("Unauthorized action accepted")
                denied_readback=dev.get("/state")
                if denied_readback["resource_version"]!=snapshot["resource_version"] or not denied_readback["state"]["pending"]:
                    raise AssertionError("Unauthorized action changed alert")
                receipt=verify_action_result(action,writer.post("/actions",action))
                replayed=writer.post("/actions",action)
                if replayed!=receipt:raise AssertionError("Operation replay differs")
                after=dev.get("/state")
                if after["state"]["pending"] or after["state"]["acknowledged"]!=1:raise AssertionError("Alert still pending")
                emit("acknowledge",action=action,unauthorized_status=rejected,before=snapshot,denied_readback=denied_readback,after=after,receipt=receipt,replayed=replayed)
            else:
                replayed=writer.post("/actions",action)
                if snapshot["state"]["pending"] or snapshot["state"]["acknowledged"]!=1 or replayed!=receipt:
                    raise AssertionError("Restart lost persisted action")
                emit("recovered",snapshot=snapshot,replayed=replayed)
            emit("observe", job=job, ride=ready, ray={k:live[k] for k in ("submission_id","status","start_time")},
                 sample=obs, next_sample=obs2)
            try:
                api.controllers.stop(name, expected_job_id=job+"-wrong")
            except ApiError as error:
                if error.status != 409:
                    raise
                emit("reject", status=error.status, job=job, after=entry(job)["status"])
            else:
                raise AssertionError("A stale Job identity was accepted")
            if entry(job)["status"] != "RUNNING":
                raise AssertionError("Rejected stop changed a live Job")
        finally:
            stop_receipt = api.controllers.stop(name, expected_job_id=job)
            terminal = wait(lambda: (r if (r:=entry(job))["status"] in ("FAILED","SUCCEEDED","STOPPED") else None))
            emit("stop", job=job, receipt=stop_receipt, terminal=terminal["status"])
        if terminal["status"] != "STOPPED":
            raise AssertionError("Expected a directed stop")
        prior = job
    if inference() != model_job:
        raise AssertionError("Uninstall changed the model Job")
    credential_file.unlink()
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for key in ("id", "management", "dashboard", "endpoint", "model-service", "model-id", "output"):
        parser.add_argument("--"+key, required=True)
    for key in ("manager-token-file", "reader-token-file", "dashboard-token-file"):
        parser.add_argument("--"+key)
    parser.add_argument("--plugin-path", type=Path, help="Verified plugin installation visible to child Ray Jobs")
    parser.add_argument("--software-fixture",action="store_true",help="Developer software check only")
    print(exercise(parser.parse_args()))
