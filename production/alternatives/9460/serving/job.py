"""Manage only the exact 9460 acceptance job on its dedicated Dashboard."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import sys

from serve_qwen import APP, DASHBOARD, SCOPE, check, active_runtime


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=("submit","status","logs","remove","stop"))
    parser.add_argument("--gcs",required=True)
    args = parser.parse_args()
    active_runtime(args.gcs)
    check(args.gcs.endswith(":18379"),"private GCS required")
    token = (SCOPE/"management/ray.token").read_text().strip()
    os.environ.update(RAY_ADDRESS=args.gcs,RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=token)
    import requests
    client=requests.Session()
    client.trust_env=False
    client.headers["Authorization"]="Bearer "+token
    def get(suffix):
        response=client.get(DASHBOARD+suffix,timeout=15)
        response.raise_for_status()
        return response.json()
    check(get("/api/version")["ray_version"]=="2.60.0","wrong dashboard Ray version")
    script = Path(__file__).resolve().with_name("serve_qwen.py")
    sha = hashlib.sha256(script.read_bytes()).hexdigest()
    job = APP+"-"+sha[:12]
    py = SCOPE/"venv/bin/python"
    cmd = shlex.join([str(py), "-u", str(script), "deploy", "--gcs", args.gcs])
    api="/api/jobs/"+job
    seen = next((r for r in get("/api/jobs/") if r["submission_id"] == job), None)
    if seen:
        check(seen["entrypoint"] == cmd,"job identity changed")
    elif args.action=="submit":
        response=client.post(DASHBOARD+"/api/jobs/",json=dict(submission_id=job,entrypoint=cmd,entrypoint_num_cpus=0,
                          entrypoint_resources={"node:__internal_head__":0.001},
                          runtime_env={"env_vars":{"RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING":"0",
                                                   "HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1"}}),timeout=15)
        response.raise_for_status()
        check(response.json()["submission_id"]==job,"submit receipt differs")
        seen=get(api)
        check(seen["entrypoint"]==cmd,"readback from dedicated Dashboard differs")
    else:
        raise ValueError("expected job absent")
    if args.action == "logs":
        print(get(api+"/logs")["logs"].replace(token, "[REDACTED]"))
    elif args.action == "remove":
        import ray
        from ray import serve
        from serve_qwen import owner_receipt,dashboard
        owner=json.loads(owner_receipt().read_text())
        check(owner["gcs"]==args.gcs and owner["app"]==APP and owner["sha256"]==sha
              and owner["job_id"]==seen["job_id"], "stored application owner differs from the original Job")
        current=dashboard()["applications"]
        if APP in current:
            check(current[APP]["last_deployed_time_s"]==owner["deployed"], "a newer application replaced this release")
            ray.init(address=args.gcs,namespace=APP)
            serve.delete(APP)
        check(APP not in dashboard()["applications"], "application still present")
        if get(api)["status"] in ("PENDING","RUNNING"):
            client.post(DASHBOARD+api+"/stop",timeout=15).json()
        print(json.dumps({"removed":APP,"job":job}))
    elif args.action == "stop":
        # A job stop alone leaves a detached Serve app. The caller must verify the app's owner
        # and delete it before stopping a successfully deployed service.
        import requests
        resp=requests.get(DASHBOARD+"/api/serve/applications/",headers={"Authorization":"Bearer "+token},timeout=8)
        resp.raise_for_status()
        check(APP not in resp.json()["applications"], "remove this exact Serve application first")
        print(json.dumps({"stopped":client.post(DASHBOARD+api+"/stop",timeout=15).json(),"job":job}))
    else:
        print(json.dumps({"status":get(api)["status"],"job":job,"sha256":sha}))


if __name__=="__main__":
    main()
