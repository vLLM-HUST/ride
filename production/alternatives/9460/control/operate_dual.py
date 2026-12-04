"""Dispatch the dual-model qualification to the bound 9460 head without copying secrets."""
import json
import subprocess
import sys
from operate import BASE, KUBE, ROOT, invoke


def main():
    inputs=sys.argv[1:]
    if not inputs or inputs[0] in ("-h","--help"):
        from dual_models import main as usage
        sys.argv=[sys.argv[0],"--help"];usage();return
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)
    head,=[p["metadata"]["name"] for p in pods["items"] if p["metadata"]["labels"].get("ray.io/node-type")=="head"
           and not p["metadata"].get("deletionTimestamp") and p["status"]["phase"]=="Running"]
    manifest=json.loads((ROOT/"dual-artifacts.json").read_bytes())
    module=(ROOT/"mod_lifecycle.py").read_text()
    bootstrap="import sys,types\nmod=types.ModuleType('mod_lifecycle')\nsys.modules[mod.__name__]=mod\nexec("+repr(module)+",mod.__dict__)\n"
    raw=(bootstrap+"MODEL_ARTIFACTS="+repr(manifest)+"\n").encode()+(ROOT/"dual_models.py").read_bytes()
    try:
        result=invoke(KUBE+["exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-",*inputs],raw)
        print(result.stdout.decode(),end="")
    except subprocess.CalledProcessError as e:
        raise SystemExit(e.stderr.decode(errors="replace"))


if __name__=="__main__":
    main()
