"""Generate via the authorized service head and its ordinary Serve HTTP endpoint."""
import argparse
import json
import time
import uuid
from pathlib import Path
from release import access, state_dir, check_platform, code_for, owned_job, fetch_job


def query(profile,message,model):
    import requests
    client=requests.Session()
    client.trust_env=False
    url=f'http://127.0.0.1:{profile["http_port"]}/{profile["application"]}/v1/chat/completions'
    response=client.post(url,json={"model":model,"temperature":0,"max_tokens":128,
                       "messages":[{"role":"user","content":message}]})
    response.raise_for_status()
    answer=response.json()
    if answer["model"]!=model or answer["usage"]["completion_tokens"]<1:raise RuntimeError("Incomplete model reply")
    return answer


def main():
    import inspect
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    parser.add_argument("model")
    parser.add_argument("message")
    args=parser.parse_args()
    with state_dir(args.directory) as state:
        current=state.row["current"]
        if not current or state.row["pending"]:raise ValueError("No verified active release")
        release=state.release(current)
        profile=release["profile"]
        check_platform(profile)
        job=owned_job("ride-"+current["run"],code_for(current["run"],release))
        if job["status"]!="RUNNING" or args.model not in profile["models"]:raise ValueError("Invalid service or model")
        task=inspect.getsource(query)
        call="query_task.remote("+",".join(repr(x) for x in (profile,args.message,args.model))+")"
        code="import json,ray\nray.init(address='auto')\n"+task+"\nquery_task=ray.remote(num_cpus=0,max_retries=0,resources="+repr({"node:"+profile["head"]:0.001})+")(query)\nprint('RIDE_RESPONSE '+json.dumps(ray.get("+call+")))\n"
        name="ride-client-"+uuid.uuid4().hex
        owned_job(name,code,submit_if_absent=True)
    while (row:=fetch_job(name)) and row["status"] in ("PENDING","RUNNING"):time.sleep(1)
    if not row or row["status"]!="SUCCEEDED":raise RuntimeError("Request Job failed: "+name)
    logs=access.api("/api/jobs/"+name+"/logs")["logs"]
    result,=[json.loads(l.removeprefix("RIDE_RESPONSE ")) for l in logs.splitlines() if l.startswith("RIDE_RESPONSE ")]
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=="__main__":
    main()
