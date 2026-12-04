"""Remove an owned test wheel from its install target, probe the live model, then restore the fixture."""
import hashlib
import importlib.metadata as md
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from zipfile import ZipFile


def require(value, message):
    if not value:
        raise ValueError(message)


def main():
    from ride.sdk import RideClient

    generation, runtime, model_job, operation, capsule, workflow_source = sys.argv[1:]
    require(re.fullmatch("[0-9a-f]{20}", capsule) and re.fullmatch("[a-z0-9-]{2,35}", operation), "Invalid scope")
    base = Path("/workspace/home/ride-production-260")
    release = base/"control/releases"/capsule
    site = release/"plugins"
    require(Path(os.environ["PYTHONPATH"])==site and json.loads((base/"active.json").read_bytes())["run"]==generation, "Unexpected active target")
    scope, = [p.parent for p in (base/"control-state"/generation).glob("*/runtime-owner.json")
              if json.loads(p.read_bytes())["runtime"]==runtime]
    folder = scope/"p8"/operation
    events = [json.loads(line) for line in (folder/"events.jsonl").read_text().splitlines()]
    service = json.loads((folder/"config.json").read_bytes())["model_service"]
    api = RideClient("http://127.0.0.1:18676", timeout=10)
    require(api.status()["run_id"]==runtime and api.models.describe(service)["job_id"]==model_job
            and all(e["job"]==model_job for e in events if e["event"]=="chat"), "Model or runtime changed")
    plugin = md.distribution("ride-readiness-history-mod")
    require(Path(plugin.locate_file("")).resolve()==site and
            api.controllers.describe("review-"+operation)["job_status"]=="STOPPED", "Test Mod still running or wrong install target")
    wheel, = (release/"wheels").glob("ride_readiness_history_mod-*.whl")
    require(hashlib.sha256(wheel.read_bytes()).hexdigest()==json.loads((release/"packages.json").read_bytes())[wheel.name],"Wheel drift")
    with ZipFile(wheel) as package:
        entries=package.namelist()
        roots=sorted({n.split("/")[0] for n in entries})
        require(roots==["readiness_history","ride_readiness_history_mod-0.1.0.dist-info"],"Unexpected wheel layout")
        for n in entries:
            if n.endswith("RECORD"):continue
            require((site/n).read_bytes()==package.read(n),"Incorrect installed file")
    backup=folder/"uninstall-rollback"
    backup.mkdir(mode=0o700,exist_ok=False)
    moved=[]
    official={ep.name for ep in md.entry_points(group="ride.controllers")}-{"readiness-history"}
    try:
        for root in roots:
            require(not (site/root).is_symlink(),"Unexpected symlink")
            (site/root).rename(backup/root)
            moved.append(root)
        # Use the independent SDK verifier under a fresh interpreter after removing the installed files.
        child="import sys; sys.argv=['uninstall_check.py',sys.argv[1],'--management','http://127.0.0.1:18676']; exec(compile(sys.stdin.read(),'uninstall_check.py','exec'))"
        subprocess.run([sys.executable,"-c",child,str(folder)],input=workflow_source.encode(),stdout=sys.stderr,check=True)
        remain={ep.name for ep in md.entry_points(group="ride.controllers")}
        require(remain==official,"An unrelated plugin changed")
        result=json.loads((folder/"uninstall-readback.json").read_bytes())
        require(result["model_job"]==model_job and result["runtime_run_id"]==runtime, "Unexpected post-uninstall model")
        result.update(remaining_entry_points=sorted(remain),removed_installed_directories=roots)
    finally:
        for root in reversed(moved):
            (backup/root).rename(site/root)
        backup.rmdir()
    require(md.distribution("ride-readiness-history-mod").version==plugin.version, "Acceptance fixture not restored")
    result["restored_fixture"]=plugin.version
    print(json.dumps(result))

if __name__=="__main__":main()
