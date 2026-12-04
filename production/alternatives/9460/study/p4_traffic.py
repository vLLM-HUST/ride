"""Generate real streaming requests and collect their exact LLMServer access records."""
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time

from bridge import TOOLS,check


def exercise(endpoint,model,run_id,down,at_target):
    import httpx
    seen={}
    mutex=threading.Condition()
    def stream(i):
        request=f"ride-p4-{run_id}-{i}"
        body=dict(model=model,messages=[dict(role="user",content="Count ascending integers, separated by a space.")],
                  max_tokens=512,ignore_eos=True,temperature=0,stream=True,stream_options={"include_usage":True})
        row=dict(request=request,submitted=time.time(),first=None,done=False,tokens=None,content_chunks=0)
        try:
            with httpx.Client(timeout=None,trust_env=False) as client,client.stream("POST",endpoint+"/v1/chat/completions",
                    json=body,headers={"x-request-id":request}) as reply:
                row["http"]=reply.status_code
                reply.raise_for_status()
                for line in reply.iter_lines():
                    if not line.startswith("data:"):continue
                    item=line[5:].strip()
                    if item=="[DONE]":
                        row["done"]=True
                        break
                    data=json.loads(item)
                    if data.get("usage"):row["tokens"]=data["usage"]
                    if any(choice["delta"].get("content") for choice in data["choices"]):
                        row["content_chunks"]+=1
                        if row["first"] is None:
                            row["first"]=time.time()
                            with mutex:
                                seen[i]="started"
                                mutex.notify_all()
        except Exception as exc:
            row["error"]=type(exc).__name__+": "+str(exc)[:200]
        finally:
            row["end"]=time.time()
            with mutex:
                seen[i]="ended"
                mutex.notify_all()
        return row
    with ThreadPoolExecutor(max_workers=16) as pool:
        attempts=[pool.submit(stream,i) for i in range(16)]
        with mutex:
            mutex.wait_for(lambda:list(seen.values()).count("started")>=8 or len(seen)==16,timeout=180)
        # The deadline above is an observation bound. All requests still run to their own end.
        transition=down()
        samples=at_target()
        return dict(requests=[f.result() for f in attempts],transition=transition,samples=samples)


def access(ray,before,rows):
    import sys
    sys.path.insert(0,str(TOOLS))
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    import access_records
    ray.cloudpickle.register_pickle_by_value(access_records)
    groups={}
    for replica in before["replicas"]:
        groups.setdefault(replica["node_id"],[]).append((replica["replica_id"],replica["pid"]))
    read=ray.remote(num_cpus=0,max_retries=0)(access_records.serve_lines)
    ids={r["request"] for r in rows}
    refs=[read.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(
        before["application"],before["deployment"],members,ids) for node,members in groups.items()]
    return ray.get(refs,timeout=90)
