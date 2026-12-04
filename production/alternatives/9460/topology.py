"""Split only the four-device 9460 campaign's worker group, after stopping its private Ray.

First release two own workers. Place their two replacements on the other physical host.
Never request more than the original four cards. Run on the authorized Kubernetes management host.
"""
import argparse
import copy
import json
import subprocess
import time

NS='coder-workspaces'
CLUSTER='ray-admin-myc-ride-prod-260'
UID='d78af184-4292-470a-91a7-1b631a1de800'
ALTERNATE='host-192-168-0-4'
BASE=['kubectl','-n',NS]


def get(*args):
    return json.loads(subprocess.check_output(BASE+list(args)+['-o','json']))


def bound():
    rc=get('get','raycluster',CLUSTER)
    if rc['metadata']['uid']!=UID:
        raise ValueError('Different workspace cluster')
    return rc


def pods():
    return get('get','pods','-l','ray.io/cluster='+CLUSTER)['items']


def patch(rc, groups):
    ops=[dict(op='test',path='/metadata/uid',value=UID),dict(op='test',path='/metadata/resourceVersion',value=rc['metadata']['resourceVersion']),
         dict(op='replace',path='/spec/workerGroupSpecs',value=groups)]
    subprocess.run(BASE+['patch','raycluster',CLUSTER,'--type=json','-p',json.dumps(ops)],check=True)


def stable(level):
    start=time.monotonic()
    while time.monotonic()-start<600:
        ps=pods()
        if len(ps)==level and all(not p['metadata'].get('deletionTimestamp') and
                                  any(c['type']=='Ready' and c['status']=='True' for c in p['status'].get('conditions',[])) for p in ps):
            return ps
        time.sleep(3)
    raise TimeoutError('Inspect the owned pods before retrying')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--outer-job',required=True)
    a=p.parse_args()
    rc=bound()
    ps=pods()
    head,=[p for p in ps if p['metadata']['labels'].get('ray.io/node-type')=='head']
    head_name=head['metadata']['name']
    if head['spec']['nodeName']==ALTERNATE:
        raise ValueError('Head already on planned alternate host')
    probe="""import json,sys,urllib.request,os
url='http://127.0.0.1:8265/api/jobs/'+sys.argv[1]
req=urllib.request.Request(url,headers={'Authorization':'Bearer '+os.getenv('RAY_AUTH_TOKEN','')})
with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=8) as r:job=json.load(r)
if job.get('submission_id')!=sys.argv[1] or job['status'] not in ('STOPPED','SUCCEEDED'):raise ValueError('Private reservation must be shut down')
print(job['submission_id'],job['status'])
"""
    if not a.outer_job.startswith('ride-9460-private-'):
        raise ValueError('Expected dedicated workspace reservation')
    subprocess.run(BASE+['exec',head_name,'-c','ray-head','--','python','-c',probe,a.outer_job],check=True)
    groups=rc['spec']['workerGroupSpecs']
    if len(groups)==1:
        g=groups[0]
        if g['groupName']!='npu-worker' or g['replicas'] not in (1,3):
            raise ValueError('Unexpected worker shape')
        if g['replicas']==3:
            g.update(replicas=1,minReplicas=1,maxReplicas=1)
            patch(rc,groups)
        stable(2)
        rc=bound();groups=rc['spec']['workerGroupSpecs']
        if len(groups)!=1 or groups[0]['replicas']!=1:raise ValueError('Topology changed during operation')
        sibling=copy.deepcopy(groups[0]);sibling.update(groupName='ride-npu-peer',replicas=2,minReplicas=2,maxReplicas=2)
        sibling['template']['spec']['nodeSelector']['kubernetes.io/hostname']=ALTERNATE
        patch(rc,groups+[sibling])
    ps=stable(4)
    hosts=[p['spec']['nodeName'] for p in ps]
    if hosts.count(ALTERNATE)!=2 or hosts.count(head['spec']['nodeName'])!=2:
        raise ValueError('Four Ready pods do not span two hosts as required')
    print(json.dumps([dict(name=p['metadata']['name'],uid=p['metadata']['uid'],ip=p['status']['podIP'],host=p['spec']['nodeName']) for p in ps],indent=2))


if __name__=='__main__':main()
