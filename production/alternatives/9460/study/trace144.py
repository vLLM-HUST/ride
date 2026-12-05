"""Verify completed .7 OpenAI streams against their exact source request IDs on genuine Ray model replicas."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlsplit
from bridge import BASE,CANDIDATE,HERE,TOOLS,VARIANT,check,current,get,keep,private,read,sha
from shape import manager

MODEL="qwen-0.5b"
TOKENIZER=Path("/data/shared_upload/myc-ride-prod-260-assets/Qwen2.5-0.5B-Instruct")
EXPECTED_WHEEL="3f0983558847059fbb4156ff06d1c3a86aa590f6775f3249cab8ab8483fa7234"


async def generate(endpoint,folder,label):
    import httpx
    from transformers import AutoTokenizer
    sys.path.insert(0,str(HERE/"benchmarks/v01"))
    from chat import prompts
    tokenizer=AutoTokenizer.from_pretrained(TOKENIZER,local_files_only=True)
    inputs=prompts(tokenizer,93101,144)
    limit=httpx.Limits(max_connections=None,max_keepalive_connections=32)
    async with httpx.AsyncClient(timeout=None,trust_env=False,limits=limit) as client:
        start=time.monotonic()
        with (folder/"requests.jsonl").open("x",buffering=1) as log:
            async def one(index):
                rid="ride-trace7-"+label+"-"+str(index)
                row=dict(request=rid,index=index,outcome="error",offset=index/1.2)
                try:
                    await asyncio.sleep(max(0,start+row["offset"]-time.monotonic()))
                    row["dispatch"]=time.monotonic()-start
                    body=dict(model=MODEL,messages=inputs[index],temperature=0,max_tokens=128,ignore_eos=True,
                              stream=True,stream_options={"include_usage":True})
                    ids=set();text=hashlib.sha256();content=False;done=False;usage=None
                    async with client.stream("POST",endpoint+"/v1/chat/completions",headers={"X-Request-ID":rid},json=body) as res:
                        row["http"]=res.status_code;res.raise_for_status()
                        for k in ("x-request-id","x-control-plane-request-id"):
                            if k in res.headers:row[k]=res.headers[k]
                        async for line in res.aiter_lines():
                            if not line.startswith("data:"):continue
                            payload=line[5:].strip()
                            if payload=="[DONE]":done=True;break
                            event=json.loads(payload)
                            check(event.get("model")==MODEL,"different stream model")
                            if event.get("id"):ids.add(event["id"])
                            for choice in event.get("choices",[]):
                                part=(choice.get("delta") or {}).get("content")
                                if part:
                                    text.update(part.encode());content=True
                                    row.setdefault("first",time.monotonic()-start)
                            if event.get("usage"):usage=event["usage"]
                    row.update(done=done,response_ids=sorted(ids),usage=usage)
                    check(done and content and len(ids)==1 and usage and usage["prompt_tokens"]==512 and
                          usage["completion_tokens"]==128,"incomplete or wrong token generation")
                    row.update(outcome="ok",output_sha256=text.hexdigest())
                except Exception as error:row["error_type"]=type(error).__name__;row["error"]=str(error)[:180]
                finally:
                    row["end"]=time.monotonic()-start
                    log.write(json.dumps(row,sort_keys=True)+"\n")
            await asyncio.gather(*(one(i) for i in range(144)))


def exact_join(folder):
    sys.path.insert(0,str(TOOLS))
    from audit import access_counts
    from measure import records
    raw=read(folder/"before.json");dest=read(folder/"after.json")
    check(raw==dest,"application epoch or replica changed during trace")
    rows=records(folder/"requests.jsonl")
    check(len(rows)==144 and {x["index"] for x in rows}==set(range(144)) and len({x["request"] for x in rows})==144,
          "incorrect request denominator or duplicate ID")
    ids={x["request"] for x in rows if x["outcome"]=="ok"}
    served=read(folder/"replica-access.json")["servers"]
    ready={r["replica_id"]:r for r in raw["replicas"]}
    counts=access_counts(served,raw["application"],raw["deployment"],ids,ready)
    proof={}
    pattern=re.compile(re.escape(raw["application"]+"_"+raw["deployment"])+r" (\S+) (\S+) -- (?:POST \S+ 200|CALL chat OK)")
    for server in served:
        for line in server["logs"]:
            hit=pattern.search(line)
            if hit and hit[2] in ids:
                replica,rid=hit.groups()
                proof[rid]=dict(replica=replica,node=server["node"],actor_id=ready[replica]["actor_id"],
                    pid=ready[replica]["pid"],line_sha256=hashlib.sha256(line.encode()).hexdigest())
    check(len(proof)==len(ids)==144,"incomplete source-ID-to-real-replica match")
    return dict(expected=144,completed=len(ids),matched=len(proof),counts=counts,items=proof)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("expected-run","expected-runtime","request-job","model-job","application","attempt"):
        p.add_argument("--"+k,required=True)
    a=p.parse_args()
    check(re.fullmatch("[a-z0-9-]{1,40}",a.attempt) and re.fullmatch("ride-v01-9460-dual[-a-z0-9]*",a.application),"invalid scope")
    active,token=current(a.expected_run)
    _,state,secret=manager(active,token)
    check(state["run_id"]==a.expected_runtime,"wrong Runtime")
    request,=[r for r in state["controllers"] if r["job_id"]==a.request_job and r["type"]=="request-throttling-managed" and r["ready"]]
    model,=[r for r in state["model_services"] if r["job_id"]==a.model_job and r["ready"]]
    endpoint=request["endpoint"].rstrip("/")
    check(urlsplit(endpoint).hostname in {"127.0.0.1","localhost"},"nonlocal Request Mod")
    contract=read(HERE/"trace144-contract.json")
    check(contract["candidate_wheel_sha256"]==EXPECTED_WHEEL and contract["workload"]==dict(requests=144,input_tokens=512,
          output_tokens=128,seed=93101,offered_requests_per_s=1.2,business_timeout=-1,stream=True),"different fixed trace contract")
    descriptor=read(CANDIDATE)
    identity=get(endpoint+"/identity")
    check(descriptor["sha256"]==EXPECTED_WHEEL and all(identity["source_sha256"].get(name)==expected
          for name,expected in descriptor["source_sha256"].items()),
          "wrong live plugin API or source identities")
    model_ids={r["id"] for r in get(model["endpoint"].rstrip("/")+"/v1/models")["data"]}
    check(model_ids=={MODEL,"qwen-7b"},"different dual-model catalog")
    sys.path.insert(0,str(TOOLS))
    from model_deployments import at_route
    def snapshot():
        apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
        check(set(apps)=={a.application},"more than one active Serve application")
        dep=at_route(apps,a.application,model["endpoint"],[MODEL])[MODEL]
        app=apps[a.application];deployment=app["deployments"][dep]
        check(app["status"]=="RUNNING" and deployment["status"]=="HEALTHY" and len(deployment["replicas"])==1,"unstable model deployment")
        rr=deployment["replicas"][0]
        check(rr["state"]=="RUNNING","model replica not Ready")
        return dict(application=a.application,deployment=dep,epoch=app["last_deployed_time_s"],target=1,
                    replicas=[{k:rr[k] for k in ("replica_id","actor_id","node_id","node_ip","pid","worker_id","state")}])
    folder=private(BASE/"trace-qualifications"/a.expected_run/a.attempt)
    before=snapshot()
    keep(folder/"before.json",before)
    expected=dict(generation=a.expected_run,runtime=a.expected_runtime,app=a.application,request_job=a.request_job,model_job=a.model_job,
                  request_endpoint=endpoint,model_endpoint=model["endpoint"],application=a.application,deployment=before["deployment"],
                  candidate=VARIANT,contract_sha256=sha(HERE/"trace144-contract.json"),source_sha256=identity["source_sha256"],model=MODEL,sample_size=144,seed=93101,rate=1.2,
                  input_tokens=512,output_tokens=128,business_timeout=-1)
    keep(folder/"run.json",expected)
    check(not (folder/"requests.jsonl").exists(),"attempt already started; evidence immutable")
    asyncio.run(generate(endpoint,folder,a.attempt))
    keep(folder/"after.json",snapshot())
    import ray
    import access_records
    ray.cloudpickle.register_pickle_by_value(access_records)
    access_records.collect(folder,active["gcs"])
    result=exact_join(folder)
    keep(folder/"exact-joins.json",result)
    print(json.dumps(dict(run=a.expected_run,runtime=a.expected_runtime,attempt=a.attempt,expected=144,
        matched=result["matched"],counts=result["counts"],files={x.name:sha(x) for x in folder.glob("*") if x.is_file()})))


if __name__=="__main__":
    os.umask(0o077)
    main()
