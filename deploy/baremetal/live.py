"""Independent readback of Ray, Serve and the OpenAI endpoint from the head."""
import json
import os
from pathlib import Path
import sys
import time
from urllib.request import Request, urlopen


def fetch(url, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data=data, headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=timeout) as r:
        return json.load(r)


def main():
    import ray
    from ray import serve
    from ray.dashboard.modules.job.sdk import JobSubmissionClient
    action, plan_path, inventory, *extra = sys.argv[1:]
    plan = json.loads(Path(plan_path).read_text())
    c = json.loads(Path(inventory).read_text())
    ip = c["nodes"][0]["ip"]
    dashboard = plan["ray"]["address"]
    spec, = plan["model_services"]
    route = "/"+spec["id"]
    if action == "logs":
        from ride.sdk import RideClient
        status = RideClient(plan["management"]["endpoint"]).status()
        matches = [s for key in ("controllers","model_services") for s in status.get(key,[])
                   if isinstance(s,dict) and s.get("id")==extra[0]]
        if len(matches)!=1 or not matches[0].get("job_id"): raise ValueError("No unique live Job for component")
        print(JobSubmissionClient(dashboard).get_job_logs(matches[0]["job_id"]))
        return
    ray.init(address=f"{ip}:{c['ports']['gcs']}")
    if action == "nodes":
        deadline=time.monotonic()+120
        expected={n["ip"]:n["devices"] for n in c["nodes"]}
        while True:
            live=[n for n in ray.nodes() if n["Alive"]]
            actual={n["NodeManagerAddress"]:n["Resources"].get("GPU" if c["hardware"]=="nvidia" else "NPU",0) for n in live}
            if all(actual.get(k)==v for k,v in expected.items()) and (c["mode"]=="existing" or actual==expected): break
            if time.monotonic()>deadline: raise RuntimeError(f"Ray node mismatch: expected {expected}, observed {actual}")
            time.sleep(2)
        print(json.dumps(live,default=str))
        return
    if action=="proxy":
        if c["mode"]=="dedicated":
            serve.start(http_options={"host":ip if len(c["nodes"])==1 else "0.0.0.0","port":c["ports"]["serve"],"request_timeout_s":None})
        else:
            info=serve.status()
            if not info.proxies: raise RuntimeError("Existing cluster must provide an authorized Serve proxy")
        return
    def matching():
        data=fetch(dashboard+"/api/serve/applications/")
        return [a for a in data["applications"].values() if a.get("route_prefix")==route]
    if action=="retired":
        deadline=time.monotonic()+120
        while matching():
            if time.monotonic()>deadline: raise RuntimeError("Serve application still present")
            time.sleep(2)
        return
    apps=matching()
    if len(apps)!=1 or apps[0]["status"]!="RUNNING": raise RuntimeError("Native application unavailable")
    replicas=[r for d in apps[0]["deployments"].values() if "LLMServer" in d["name"]
              for r in d["replicas"] if r["state"]=="RUNNING"]
    if len(replicas)!=c["model"]["replicas"]: raise RuntimeError("Native LLMServer replica count mismatch")
    response=fetch(spec["endpoint"]+"/v1/chat/completions",{"model":spec["model"],"messages":[{"role":"user","content":"Name one planet."}],"max_tokens":32},timeout=None)
    if not response["choices"][0]["message"]["content"] or response["usage"]["completion_tokens"]<=0:
        raise RuntimeError("Generation missing")
    print(json.dumps({"endpoint":spec["endpoint"],"management":plan["management"]["endpoint"],"replicas":replicas,"generation":response}))


if __name__=="__main__":
    main()
