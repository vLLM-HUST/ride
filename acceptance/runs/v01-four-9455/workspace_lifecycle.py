"""Deploy a single isolated two-model acceptance application in the pinned 9455 workspace."""
import argparse
import json
import re
import shlex
import time
import uuid
from pathlib import Path

from jobs import api, folder

SESSION = "session_2026-12-03_17-51-15_681860_1"
ROOT = "/data/shared_upload/myc-ride-v01-4010838d"


def entrypoint(name, source):
    import base64, zlib
    payload = base64.b64encode(zlib.compress(source.encode())).decode()
    command = f"import base64,zlib;exec(compile(zlib.decompress(base64.b64decode({payload!r})),{name!r},'exec'))"
    return shlex.join(["python3", "-u", "-c", command])


def submit(name, source):
    return api("/api/jobs/", {"submission_id": name, "entrypoint": entrypoint(name, source), "entrypoint_num_cpus": 0})


def deployment(run):
    src = (folder/"cluster_job.py").read_text()
    helper, rest = src.split("\ndriver=", 1)
    tail = rest.split("\nfrom ray.util.scheduling_strategies", 1)[1]
    start = helper.index("    wheels =")
    end = helper.index("    print", start)
    lock = json.loads((folder/"wheel-lock.json").read_text())
    helper = helper[:start] + f"    lock = {lock!r}\n    wheels = [source / f for f in lock]\n    for w in wheels:\n        assert hashlib.file_digest(w.open('rb'),'sha256').hexdigest()==lock[w.name]\n" + helper[end:]
    member = (folder/"cluster_member.py").read_text()
    marker = '                for check in checks:'
    member = member.replace(marker, '                print("LIFECYCLE_READY",job,actual,flush=True)\n                wait(lambda:(run/"accept").exists() or (run/"remove").exists(),2400)\n                if (run/"remove").exists(): checks=[]\n'+marker)
    member = member.replace('            except Exception as e:', '                if checks: print("LIFECYCLE_ACCEPTED",job,flush=True)\n                wait(lambda:(run/"remove").exists(),2400)\n            except Exception as e:')
    member = member.replace('print("CHECK_ERROR",name,str(e),flush=True)', 'print("CHECK_ERROR",name,str(e),flush=True)\n                raise')
    return helper+"\ndriver="+repr(member)+"\nrun_id="+repr(run)+"\nfrom ray.util.scheduling_strategies"+tail


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["deploy","accept","remove"])
    parser.add_argument("run", help="Unique lifecycle- prefix and 8–20 lowercase letters/digits")
    args = parser.parse_args()
    if not re.fullmatch(r"lifecycle-[a-z0-9]{8,20}", args.run):
        parser.error("invalid run name")
    if api("/api/version")["session_name"] != SESSION:
        raise RuntimeError("workspace session identity mismatch")
    name = "ride-v01-"+args.run
    if args.action == "deploy":
        submit(name, deployment(args.run))
    else:
        row = api("/api/jobs/"+name)
        if (row["submission_id"] != name or row["status"] != "RUNNING"
                or row["entrypoint"] != entrypoint(name, deployment(args.run))):
            raise RuntimeError("expected this exact running deployment")
        signal_name = name + "-" + args.action + "-" + uuid.uuid4().hex[:8]
        marker = str(Path(ROOT)/args.run/args.action)
        submit(signal_name, f"from pathlib import Path;p=Path({marker!r});assert (p.parent/'head').exists();p.touch()")
    tag = {"deploy":"LIFECYCLE_READY","accept":"LIFECYCLE_ACCEPTED","remove":"REMOVAL dual STOPPED []"}[args.action]
    deadline = time.monotonic()+1200
    while time.monotonic()<deadline:
        row = api("/api/jobs/"+name)
        lines = api("/api/jobs/"+name+"/logs")["logs"].splitlines()
        match = next((line for line in lines if tag in line and "base64" not in line ), None)
        if match and (args.action!="remove" or row["status"]=="SUCCEEDED"):
            result = dict(run=args.run, action=args.action, job=name, status=row["status"], log=match, unix=time.time())
            path = folder/(args.run+"-"+args.action+".json")
            path.write_text(json.dumps(result,indent=2)+"\n")
            print(json.dumps(result),flush=True)
            return
        if row["status"] in ("FAILED","STOPPED","SUCCEEDED"):
            raise RuntimeError(f"{name}: {row['status']} before {tag}")
        time.sleep(3)
    raise TimeoutError(tag)


if __name__=="__main__":
    main()
