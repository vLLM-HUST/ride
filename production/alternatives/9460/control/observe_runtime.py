"""Read the production inspector on the owned head using archived or current target identities."""
import argparse
import json
from pathlib import Path
from operate import BASE,KUBE,ROOT,invoke

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--application',required=True)
    p.add_argument('--service',required=True)
    p.add_argument('--controller',action='append',default=[])
    p.add_argument('--deployment',action='append',required=True)
    p.add_argument('--request-port',type=int)
    p.add_argument('--request-token-file', type=Path, help='Local path on the head to the scoped receipt-reader credential')
    p.add_argument('--action-id',action='append',default=[])
    args=p.parse_args()
    pods=json.loads(invoke(KUBE+['get','pod','-l','ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head','-o','json']).stdout)
    head,=[row['metadata']['name'] for row in pods['items'] if row['status']['phase']=='Running' and not row['metadata'].get('deletionTimestamp')]
    cfg=dict(workspace='admin/myc-ride-prod-260',application=args.application,
             management=dict(endpoint='http://127.0.0.1:18676'),dashboard=dict(endpoint='http://127.0.0.1:18675',token_file=BASE+'/management/ray.token'),
             controllers=args.controller,model_services=[args.service],deployments=args.deployment,inspect_resources=True)
    if args.request_port:
        cfg.update(request=dict(endpoint=f'http://127.0.0.1:{args.request_port}'),action_ids=args.action_id,inspect_program_ids=True)
        if args.request_token_file:
            key=args.request_token_file
            if not key.is_relative_to(Path(BASE)/'mixed-study') or '..' in key.parts or key.name!='request-writer':
                raise ValueError('Expected the private mixed run credential')
            cfg['request']['token_file']=str(key)
    script=(ROOT.parents[3]/'production/operations/inspect_runtime.py').read_text()
    run="exec(compile("+repr(script)+",'inspect_runtime.py','exec'),variables := {'__name__':'ride_inspect'}); import json,sys; print(json.dumps(variables['snapshot'](json.loads(sys.argv[1]))))"
    result=invoke(KUBE+['exec',head,'-c','ray-head','--',BASE+'/venv/bin/python','-c',run,json.dumps(cfg)])
    print(result.stdout.decode().strip())

if __name__=='__main__':
    main()
