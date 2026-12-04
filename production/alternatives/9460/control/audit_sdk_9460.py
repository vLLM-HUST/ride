"""Check exported SDK action details and directly re-read both terminal Jobs."""
import json
from pathlib import Path
import sys
from operate import BASE,KUBE,invoke

def check(value,message):
    if not value:
        raise ValueError(message)

def main():
    raw=json.loads(Path(sys.argv[1]).read_text())
    same=lambda item:[e for e in raw["events"] if e["event"]==item]
    chats=same("chat")
    check(len(chats)==2 and all(e["job"]==raw["model_job"] and e["response"]["model"]=="qwen-7b"
          and e["response"]["usage"]["completion_tokens"]>0 for e in chats),"Two real model generations required")
    ack,=same("acknowledge")
    recovery,=same("recovered")
    check(ack["unauthorized_status"]==403 and ack["before"]["resource_version"]==ack["denied_readback"]["resource_version"]
          and ack["denied_readback"]["state"]["pending"] and not ack["after"]["state"]["pending"],"Unauthorized write or missing state transition")
    check(ack["receipt"]==ack["replayed"]==recovery["replayed"] and recovery["snapshot"]["state"]["acknowledged"]==1,
          "Operation or state diverged across restart")
    observed=same("observe")
    jobs=[o["job"] for o in observed]
    check(len(set(jobs))==2 and jobs==[e["job"] for e in same("stop") if e["terminal"]=="STOPPED"]
        and jobs==[e["job"] for e in same("reject") if e["status"]==409 and e["after"]=="RUNNING"],"Controller generations differ")
    for o in observed:
        check(o["ride"]["ready"] and o["ray"]["submission_id"]==o["job"] and o["ray"]["status"]=="RUNNING"
              and o["sample"]["identity"][1]==raw["model_job"],"Ray, Mod and Runtime identities differ")
    script="""
import json,os,sys,urllib.request,urllib.error
from pathlib import Path
base=Path('/workspace/home/ride-production-260')
a=json.loads((base/'active.json').read_bytes())
if a['run']!=sys.argv[1]:raise ValueError('wrong generation')
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
for job in sys.argv[2:]:
    for port,key in [(18675,Path(a['token_file']).read_text().strip()),(8265,os.environ.get('RAY_AUTH_TOKEN',''))]:
        req=urllib.request.Request(f'http://127.0.0.1:{port}/api/jobs/{job}',headers={'Authorization':'Bearer '+key})
        try:
            with opener.open(req,timeout=8) as r: row=json.load(r)
        except urllib.error.HTTPError as e:
            if port!=8265 or e.code!=404:raise
            print(json.dumps(dict(port=port,job=job,http=e.code)))
        else:
            if port!=18675 or row['submission_id']!=job or row['status']!='STOPPED':raise ValueError('unexpected job state')
            print(json.dumps(dict(port=port,job=job,http=200,status=row['status'])))
"""
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    head,=[p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running"]
    result=invoke(KUBE+["exec",head,"-c","ray-head","--",BASE+"/venv/bin/python","-c",script,raw["generation"],*jobs])
    print(json.dumps(dict(runtime=raw["runtime"],observations=[json.loads(x) for x in result.stdout.splitlines()],
                        real_model_request_ids=[c["request_id"] for c in chats],operation=ack["action"]["operation_id"],
                        physical_uninstall="NOT RUN"),indent=2))
if __name__=="__main__":main()
