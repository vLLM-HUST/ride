"""Return compact progress from one scoped Ray Job without moving its entire log."""
import json,re,shlex,sys
from access import ssh
name=sys.argv[1]
if not re.fullmatch(r"framework[a-z0-9]+|mb0-framework-tm[124]",name):raise ValueError(name)
code=f"""import requests,json
s=requests.Session();s.trust_env=False
url='http://10.72.0.169:8265/api/jobs/ride-v01-'+{name!r}
r=s.get(url,timeout=8)
if r.status_code==404:print(json.dumps({{'status':'NOT_SUBMITTED'}}))
else:
 r.raise_for_status();row=r.json()
 log=s.get(url+'/logs',timeout=15).json()['logs']
 tags=[l.split(' FRAMEWORK ')[-1].strip() for l in log.splitlines() if ' FRAMEWORK ' in l and len(l)<450]
 print(json.dumps(dict(status=row['status'],events=len(tags),last=tags[-1] if tags else '',soak_checks=tags.count('soak'))))
"""
print(ssh(shlex.join(["python3","-c",code])).decode().strip())
