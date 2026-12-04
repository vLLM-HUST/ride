"""Read the dedicated workspace and its enclosing KubeRay Job across a scoped RIDE removal."""
import argparse
import json
from pathlib import Path
import re
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"control"))
from operate import KUBE,invoke


def inspect(run):
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",run):
        raise ValueError("invalid private generation")
    pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)["items"]
    identities={}
    for pod in pods:
        owner,=[o for o in pod["metadata"]["ownerReferences"] if o["controller"]]
        if owner["kind"]!="RayCluster" or owner["name"]!="ray-admin-myc-ride-prod-260" or pod["status"]["phase"]!="Running":
            raise ValueError("workspace owner or pod state changed")
        identities[pod["metadata"]["name"]]=dict(uid=pod["metadata"]["uid"],raycluster_uid=owner["uid"],
             node=pod["spec"]["nodeName"],kind=pod["metadata"]["labels"]["ray.io/node-type"],ip=pod["status"]["podIP"])
    if len(identities)!=4 or len({p["raycluster_uid"] for p in identities.values()})!=1:
        raise ValueError("wrong inventory")
    head,=[name for name,p in identities.items() if p["kind"]=="head"]
    script="""import json,sys,requests
with requests.Session() as s:
 s.trust_env=False
 base='http://127.0.0.1:8265'
 response=s.get(base+'/api/jobs/'+sys.argv[1],timeout=8);response.raise_for_status();j=response.json()
 version=s.get(base+'/api/version',timeout=8);version.raise_for_status()
 active=json.load(open('/workspace/home/ride-production-260/active.json'))
 if active['run']!=sys.argv[1] or j['submission_id']!=active['run'] or j['status']!='RUNNING':raise ValueError('wrong enclosing owner')
 print(json.dumps(dict(outer_ray=version.json()['ray_version'],owner_job=j['submission_id'],owner_driver=j['job_id'],status=j['status'],started=j['start_time'],private_gcs=active['gcs'])))
"""
    outer=json.loads(invoke(KUBE+["exec",head,"-c","ray-head","--","python","-c",script,run]).stdout)
    return dict(pods=identities,**outer)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("generation");args=p.parse_args()
    print(json.dumps(inspect(args.generation),indent=2))
