"""Physically retire the qualification-only distribution while keeping the same real service."""
import argparse
import base64
import csv
import hashlib
import importlib
import io
import json
import os
from pathlib import Path
import sys
import time
import zipfile

WHEEL="ride_readiness_history_mod-0.1.0-py3-none-any.whl"
DIGEST="246a5ec9873f06a94ea54d9e8744ca2c02e87fc2b2ffcf0387102dfaf5d6d5e3"
PREFIXES={"readiness_history","ride_readiness_history_mod-0.1.0.dist-info"}


def retire_site(run,remove,site):
    """Verify every installed wheel byte before atomically detaching this single Mod."""
    temp=site.parent
    if (site.name!="addon-site" or not temp.is_absolute() or not temp.name.startswith("ride-production-")
            or temp.is_symlink() or temp.stat().st_uid!=os.geteuid() or temp.stat().st_mode&0o077
            or (temp/"run-binding").read_text()!=run):
        raise ValueError("Unexpected per-generation plugin environment")
    source=temp/WHEEL
    if source.is_symlink() or hashlib.sha256(source.read_bytes()).hexdigest()!=DIGEST:
        raise ValueError("Unexpected qualification wheel bytes")
    with zipfile.ZipFile(source) as wheel:
        names=set(wheel.namelist())
        record,=[p for p in names if p.endswith(".dist-info/RECORD")]
        rows=list(csv.reader(io.StringIO(wheel.read(record).decode())))
        if len(rows)!=len(names) or {r[0] for r in rows}!=names:
            raise ValueError("Wheel RECORD does not cover each file")
        for name,checksum,length in rows:
            path=Path(name)
            if path.is_absolute() or ".." in path.parts or path.parts[0] not in PREFIXES:
                raise ValueError("Record contains an unowned path")
            raw=wheel.read(name)
            encoded=base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).decode().rstrip("=")
            if name!=record and (checksum!="sha256="+encoded or len(raw)!=int(length)):
                raise ValueError("Invalid wheel member digest")
        retired=temp/"retired-addon"
        mark=temp/"addon-removed"
        intent=temp/"addon-removal-intent"
        if not site.exists() and not retired.exists() and intent.is_file() and intent.read_text()==DIGEST:
            mark.write_text(DIGEST)
        if mark.exists() and mark.read_text()==DIGEST and not site.exists() and not retired.exists():
            return {"status":"removed","wheel":DIGEST,"record_files":len(names)}
        root=site if site.exists() else retired
        if root.is_symlink() or not root.is_dir() or (site.exists() and retired.exists()):
            raise ValueError("Ambiguous plugin root")
        contents=list(root.rglob("*"))
        present={str(p.relative_to(root)) for p in contents if p.is_file()}
        if (any(p.is_symlink() for p in contents) or not present<=names or (root==site and present!=names)
                or (root==retired and (not intent.is_file() or intent.read_text()!=DIGEST))):
            raise ValueError("Installed plugin files differ from exact RECORD")
        for name in present:
            if (root/name).read_bytes()!=wheel.read(name):raise ValueError("Modified installed plugin")
        if remove:
            intent.write_text(DIGEST)
            if root==site:site.rename(retired)
            for name in sorted(present):(retired/name).unlink()
            for name in sorted(PREFIXES):
                if (retired/name).exists():(retired/name).rmdir()
            retired.rmdir()
            mark.write_text(DIGEST)
            importlib.invalidate_caches()
        return {"status":"removed" if remove else "verified","wheel":DIGEST,"record_files":len(names)}


def main():
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from ride.sdk import RideClient
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("workflow",help="Developer workflow directory beneath this generation's results")
    p.add_argument("--expected-run",required=True)
    args=p.parse_args()
    scope=Path(os.environ["RIDE_RUN_DIR"])
    workflow=(scope/"results"/args.workflow).resolve(strict=True)
    if (os.environ["RIDE_SHAPE"]!="mixed" or scope.name!=args.expected_run
            or (scope/"results").resolve() not in workflow.parents):
        raise ValueError("Mixed release generation and developer workflow required")
    ready=json.loads((scope/"ready.json").read_text())
    config=json.loads((workflow/"config.json").read_text())
    events=[json.loads(l) for l in (workflow/"events.jsonl").read_text().splitlines()]
    stop=[r for r in events if r["event"]=="stop"]
    if len(stop)!=2 or any(r["terminal"]!="STOPPED" for r in stop):raise ValueError("Both developer generations must stop")
    ray.init(address=json.loads((scope/"head.json").read_text()),logging_level="ERROR")
    api=RideClient(ready["management"],token=(scope/"management.token").read_text(),timeout=30)
    fence=scope/"retire-addon"
    if fence.exists() and fence.read_text()!=args.workflow:raise ValueError("Another retirement owns the fence")
    if not fence.exists():
        with fence.open("x") as out:out.write(args.workflow)
    deadline=time.monotonic()+30
    while not (scope/"retire-fenced").exists():
        if time.monotonic()>deadline:raise TimeoutError("Retirement fence not granted")
        time.sleep(.2)
    resources=api.status()
    entries=[r for r in resources["controllers"] if r["type"]=="readiness-history"]
    target,=[r for r in entries if r["id"]==config["id"]]
    if (target["job_id"]!=stop[-1]["job"] or target["job_status"]!="STOPPED"
            or any(r["job_status"] in ("RUNNING","PENDING") for r in entries)):
        fence.unlink();(scope/"retire-fenced").unlink(missing_ok=True)
        raise ValueError("Developer plugin still has a live or mismatched job")
    model=api.models.describe(config["model_service"])
    if model["job_id"]!=ready["job"] or not model["ready"]:raise ValueError("Model identity changed")
    from ray.job_submission import JobSubmissionClient
    jobs=JobSubmissionClient(ready["dashboard"],headers={"Authorization":"Bearer "+os.environ["RAY_AUTH_TOKEN"]})
    if any(jobs.get_job_status(r["job"]).value!="STOPPED" for r in stop):raise ValueError("Independent Ray Job state differs")
    nodes={n["NodeManagerAddress"]:n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU")==1}
    if set(nodes)!=set(ready["nodes"]):raise ValueError("Four-worker binding changed")
    @ray.remote(num_cpus=0,max_retries=0)
    def check_node(run,remove):
        site=Path(os.environ["RIDE_ADDON_SITE"])
        if str(site) not in sys.path:raise ValueError("Worker is not using the owned plugin path")
        return dict(node=ray.util.get_node_ip_address(),**retire_site(run,remove,site))
    phases={}
    for label,remove in [("preflight",False),("remove",True)]:
        phases[label]=ray.get([check_node.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote(scope.name,remove)
                               for n in nodes.values()])
    sys.path.insert(0,str(scope/"qualification/production/review"))
    from uninstall_check import verify
    verified=verify(api,workflow)
    if verified["controller"].get("probe_error")!="AdapterNotInstalled" or verified["model_job"]!=ready["job"]:
        raise ValueError("Management still sees plugin adapter or model generation changed")
    (workflow/"uninstall-readback.json").write_text(json.dumps(dict(nodes=phases,**verified),indent=2)+"\n")
    fence.unlink()
    (scope/"retire-fenced").unlink(missing_ok=True)
    print(json.dumps({"removed":DIGEST,"model_job":verified["model_job"],"nodes":len(nodes)}))


if __name__=="__main__":main()
