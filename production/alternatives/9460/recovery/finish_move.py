"""Coordinate independent readback, atomic export switch, and checksum-guarded space recovery."""
import json
from pathlib import Path
import shlex
import subprocess

here=Path(__file__).resolve().parent
locks=(here.parent/'verified-7b.log').read_bytes()
receipt=(here/'nvme-copy.jsonl').read_text().splitlines()
if not receipt or receipt[-1]!='verified 11':raise SystemExit('Copy is incomplete')
host='npc-tohk-209'
def run(command, file):
    with (here/file).open('x') as out:
        subprocess.run(['ssh',host,shlex.join(command)],input=locks,stdout=out,check=True)
kubectl=['kubectl','-n','coder-workspaces']
pods=json.loads(subprocess.check_output(['ssh',host,shlex.join(kubectl+['get','pods','-l','ray.io/cluster=ray-admin-myc-ride-prod-260','-o','json'])]))
worker,=[p for p in pods['items'] if p['metadata']['name']=='ray-admin-myc-ride-prod-260-npu-worker-worker-9sxcs' and p['status']['phase']=='Running']
if not any(v.get('persistentVolumeClaim',{}).get('claimName')=='ray-admin-myc-ride-prod-260-home' for v in worker['spec']['volumes']):
    raise ValueError('Unexpected PVC')
verify=kubectl+['exec','-i',worker['metadata']['name'],'-c','ray-worker','--','/workspace/home/ride-production-260/venv/bin/python','-c',(here/'verify_peer.py').read_text()]
switch=['sudo','python3','-c',(here/'switch_weights.py').read_text()]
run(verify+['/workspace/home/ride-production-260/models/Qwen2.5-7B-Instruct'],'peer-before.jsonl')
run(switch+['switch'],'switch.log')
run(verify+['/data/shared_upload/myc-ride-prod-260-assets/Qwen2.5-7B-Instruct'],'peer-after.jsonl')
run(switch+['reclaim'],'space-reclaimed.log')
