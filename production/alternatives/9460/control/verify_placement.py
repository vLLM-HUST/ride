"""Compare direct Dashboard readbacks for the exact RIDE and observer submission IDs."""
import argparse
import json
from pathlib import Path
import requests


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("management_job")
    cli.add_argument("observer_job")
    args=cli.parse_args()
    ids=[args.management_job,args.observer_job]
    private="http://127.0.0.1:18675";outer="http://127.0.0.1:8265"
    output={}
    with requests.Session() as http:
        http.trust_env=False
        for url,auth in ((private,{"Authorization":"Bearer "+Path("/workspace/home/ride-production-260/management/ray.token").read_text().strip()}),(outer,{})):
            ver=http.get(url+"/api/version",headers=auth,timeout=5)
            ver.raise_for_status()
            rows={}
            for identifier in ids:
                reply=http.get(url+"/api/jobs/"+identifier,headers=auth,timeout=5)
                obj=reply.json() if reply.status_code==200 else {}
                rows[identifier]={"http":reply.status_code,**{k:obj.get(k) for k in ("submission_id","status","job_id","driver_node_id")}}
            output[url]={"version":ver.json(),"jobs":rows}
    print(json.dumps(output,indent=2))
    if (output[private]["version"]["ray_version"]!="2.60.0" or output[outer]["version"]["ray_version"]!="2.48.0" or
        not all(output[private]["jobs"][i]["http"]==200 and output[private]["jobs"][i]["submission_id"]==i and
                output[private]["jobs"][i]["status"]=="RUNNING" and output[outer]["jobs"][i]["http"]==404 for i in ids)):
        raise SystemExit(3)


if __name__=="__main__":
    main()
