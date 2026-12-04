"""Read the three official Ray submissions and installed plugin metadata for one sealed study."""
import argparse
import asyncio
import inspect
import sys
import hashlib
import importlib.metadata as metadata
import json
from pathlib import Path
import urllib.parse
import urllib.request


def load(path):
    return json.loads(path.read_bytes())


def check(value, message):
    if not value:
        raise ValueError(message)


def read_jobs(study, seal, expected_job):
    target = load(study / "mixed-target.json")
    op = load(study / "operator.json")
    check(hashlib.sha256((study / "mixed-plan.json").read_bytes()).hexdigest() == seal, "wrong formal manifest")
    check(target["model_job"] == op["model_job"] == expected_job and target["application"] == op["application"],
          "model/application owner differs")
    home = Path("/workspace/home/ride-production-260")
    live = load(home / "active.json")
    check(live["run"] == target["private_run"] and live["dashboard"] == op["dashboard"] == "http://127.0.0.1:18675",
          "private dashboard differs")
    token = Path(live["token_file"])
    check(token.resolve() == home / "management/ray.token", "unrecognized credential path")
    headers = {"Authorization": "Bearer " + token.read_text().strip()}
    connection = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    results = []
    transport = {}
    for name, record in sorted(op["controller_jobs"].items()):
        spec = record["spec"]
        url = live["dashboard"] + "/api/jobs/" + urllib.parse.quote(record["job_id"], safe="")
        with connection.open(urllib.request.Request(url, headers=headers), timeout=10) as response:
            ray = json.load(response)
        check(ray["submission_id"] == record["job_id"] and op["runtime_id"] in ray["submission_id"], "wrong Ray job")
        check(spec["type"] == record["type"] and spec["executor"] == "ray", "managed controller does not use Ray")
        check(hashlib.sha256(Path(spec["configuration"]).read_bytes()).hexdigest() == record["configuration_sha256"], "configuration drift")
        if name == "request":
            overlay = Path(spec["runtime_env"]["env_vars"]["PYTHONPATH"].split(":")[0])
            check(overlay.parent == home / "control/request-overlays" and overlay.name ==
                  "a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0", "unexpected Request overlay")
            # Ray normalizes its submitted runtime_env before storing it.
            actual_env = ray.get("runtime_env", {}).get("env_vars", {})
            check(actual_env.get("PYTHONPATH","").split(":")[0] == str(overlay), "Ray did not use the bound Request overlay")
            dists = metadata.distributions(path=[str(overlay)])
        else:
            dists = metadata.distributions()
        ep, = [(d, e) for d in dists for e in d.entry_points
               if e.group == "ride.controllers" and e.name == record["type"]]
        dist, entry = ep
        if name == "request":
            # Construct the actual bound upstream transport in a separate process.
            # The FastAPI lifespan is never started, so this opens no listener and submits no work.
            sys.path.insert(0, str(overlay))
            from thunderagent_controller_mod.ride_managed import upstream
            check(Path(upstream.__file__).resolve().is_relative_to(overlay), "import bypassed Request overlay")
            cfg = load(Path(spec["configuration"]))
            application = upstream.create_original_application(
                [op["model_endpoint"]], scheduler_interval=cfg["scheduler_interval_seconds"],
                metrics_interval=cfg["metrics_interval_seconds"])
            router = application.state.upstream_router
            identity = application.state.runtime_identity
            resume = inspect.getclosurevars(router._wait_for_resume).nonlocals["seconds"]
            transport = dict(diagnostic="private process; same installed construction, no lifespan or traffic",
                             source_sha256=hashlib.sha256(Path(upstream.__file__).read_bytes()).hexdigest(),
                             queue_resume_seconds=resume, model_http_timeouts=router.client.timeout.as_dict(),
                             identity_transport=identity["transport"],
                             queue_identity=identity["resume_timeout_adaptation"])
            asyncio.run(router.client.aclose())
        results.append(dict(role=name, controller_id=record["id"], job=ray["submission_id"], job_status=ray["status"],
                            entry_group=entry.group, kind=entry.name, construction=entry.value,
                            distribution=dist.metadata["Name"], distribution_version=dist.version,
                            entry_metadata_sha256=hashlib.sha256(dist.read_text("entry_points.txt").encode()).hexdigest(),
                            configuration_sha256=record["configuration_sha256"]))
    return dict(study=target["scope"], generation=live["run"], runtime=op["runtime_id"], model_job=expected_job,
                application=op["application"], manifest_sha256=seal, submissions=results,constructed_transport=transport)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("seal")
    parser.add_argument("model_job")
    args = parser.parse_args()
    print(json.dumps(read_jobs(args.study,args.seal,args.model_job),indent=2))
