"""Run the independent public-SDK workflow against one exact owned real model."""
import argparse
import hashlib
import json
import re
from pathlib import Path

from operate import BASE, KUBE, ROOT, invoke


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("generation", "runtime", "model-service", "model-job", "operation", "capsule"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--test-uninstall", action="store_true", help="Remove the stopped Mod from its owned install target and probe the real model")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9-]{2,35}", args.operation):
        parser.error("expected a new bounded operation label")
    if not re.fullmatch(r"[0-9a-f]{20}", args.capsule):
        parser.error("expected an immutable installed capsule digest")
    candidates = json.loads(invoke(KUBE + ["get", "pod", "-l",
        "ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head", "-o", "json"]).stdout)["items"]
    head, = [p["metadata"]["name"] for p in candidates if not p["metadata"].get("deletionTimestamp")
             and p["status"]["phase"] == "Running"]
    workflow = ROOT.parents[3] / "production/review/developer_accept.py"
    source = workflow.read_bytes()
    script = """
import hashlib,json,os,sys
from pathlib import Path
from ride.sdk import RideClient
generation,runtime,model,job,operation,expected = sys.argv[1:]
base=Path('/workspace/home/ride-production-260')
active=json.loads((base/'active.json').read_bytes())
if active['run']!=generation or active['dashboard']!='http://127.0.0.1:18675':raise ValueError('private generation changed')
scope,=[p.parent for p in (base/'control-state'/generation).glob('*/runtime-owner.json')
        if json.loads(p.read_bytes())['runtime']==runtime]
key=scope/'management.token'
origin='http://127.0.0.1:18676'
api=RideClient(origin,token=key.read_text().strip(),timeout=8)
target=api.models.describe(model)
if api.status()['run_id']!=runtime or target['job_id']!=job or not target['ready']:raise ValueError('model ownership changed')
source=sys.stdin.buffer.read()
if hashlib.sha256(source).hexdigest()!=expected:raise ValueError('workflow digest mismatch')
folder=scope/'p8'/operation
sys.argv=['developer_accept.py','--id','review-'+operation,'--management',origin,'--dashboard',active['dashboard'],
          '--endpoint','http://127.0.0.1:18772','--model-service',model,'--model-id','qwen-7b','--output',str(folder),
          '--plugin-path',os.environ['PYTHONPATH'],'--manager-token-file',str(key),'--dashboard-token-file',active['token_file']]
exec(compile(source,'developer_accept.py','exec'),{'__name__':'__main__'})
print(json.dumps({'generation':generation,'runtime':runtime,'model_job':job,'workflow_sha256':expected,
                  'events':[json.loads(s) for s in (folder/'events.jsonl').read_text().splitlines()]}))
"""
    command = KUBE + ["exec", "-i", head, "-c", "ray-head", "--", "env",
        "PYTHONPATH="+BASE+"/control/releases/"+args.capsule+"/plugins",
        BASE+"/venv/bin/python", "-c", script, args.generation, args.runtime, args.model_service,
        args.model_job, args.operation, hashlib.sha256(source).hexdigest()]
    if args.test_uninstall:
        verifier = (ROOT.parents[3]/"production/review/uninstall_check.py").read_text()
        command = command[:command.index("-c", command.index("--"))+1] + [
            (ROOT/"sdk_remove.py").read_text(), args.generation, args.runtime, args.model_job,
            args.operation, args.capsule, verifier]
        source = b""
    result = invoke(command, source)
    print(result.stdout.decode().splitlines()[-1])


if __name__ == "__main__":
    main()
