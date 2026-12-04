"""Close a real TCP connection only after the official Request Mod queues it for a new worker."""
import argparse
import asyncio
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

import httpx
from hooks import Operator
from measure import check, read, write
from replica_handoff import CrossHostPlacement, chat


async def exercise(root):
    cfg=read(root/"operator.json")
    sealed=root/"mixed-run"
    audit=read(sealed/"dynamic-audit.json")
    check(audit["arrivals"]>0 and audit["effects"]==6,"requires sealed completed formal workload")
    restarts=[r["effect"]["restarted"] for s in (sealed/"effects.jsonl").read_text().splitlines()
              if (r:=json.loads(s))["operation"]=="mod.restart" and "effect" in r]
    if restarts:
        new,=restarts
        kv=cfg["controller_jobs"]["kv"]
        check(new["id"]==kv["id"],"different restarted KV Mod")
        kv["job_id"]=new["job_id"]
    cfg["operation_prefix"]+="-queue-cancel"
    out=root/"cancel-waiting"
    out.mkdir(mode=0o700)
    operator=Operator(cfg,out)
    placement=CrossHostPlacement(operator,out)
    async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
        async def status():
            response=await client.get(cfg["request_endpoint"]+"/status",timeout=5)
            response.raise_for_status()
            raw=response.json()
            metric=raw["engine_metrics"][cfg["model_resource"]]
            route=raw["ordinary_request_routing"]
            return dict(unix=time.time(),telemetry=metric["telemetry_state"],handoff=metric["handoff"],
                        member=raw["members"][cfg["model_resource"]]["phase"],active=raw["active_requests"],
                        unknown=raw["unknown_requests"],waiting=route["waiting_for_replica_metrics"],selected=route["selected"])
        before=await status()
        check(before["member"]=="active" and before["waiting"]==before["active"]==0 and before["telemetry"]=="READY",
              "target must start active, healthy and idle")
        write(out/"before.json",before)
        scaled=None
        stream=None
        try:
            await asyncio.to_thread(placement.acquire)
            scaled=asyncio.create_task(asyncio.to_thread(operator.scale,True))
            stop=time.monotonic()+300
            reached=None
            while time.monotonic()<stop:
                sample=await status()
                if sample["telemetry"]=="WAITING_FOR_NEW_REPLICA_METRICS":break
                if scaled.done():
                    if scaled.exception():raise scaled.exception()
                    if reached is None:reached=time.monotonic()
                    if time.monotonic()-reached>30:raise RuntimeError("replica became and stayed ready without an observed handoff queue")
                await asyncio.sleep(.15)
            else:raise RuntimeError("no real telemetry handoff observed during this probe")
            write(out/"transition.json",sample)
            address=urlsplit(cfg["request_endpoint"])
            _,stream=await asyncio.open_connection(address.hostname,address.port)
            body=json.dumps(dict(model=cfg["traffic_model"],messages=[dict(role="user",content="Briefly explain water.")],
                                 temperature=0,max_tokens=32,stream=True)).encode()
            rid=cfg["operation_prefix"]
            header=(f"POST /v1/chat/completions HTTP/1.1\r\nHost: {address.netloc}\r\nX-Request-ID: {rid}\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n").encode()
            stream.write(header+body);await stream.drain()
            for _ in range(80):
                queued=await status()
                if queued["waiting"]==1:break
                if queued["telemetry"]!="WAITING_FOR_NEW_REPLICA_METRICS":raise RuntimeError("stream did not enter handoff queue")
                await asyncio.sleep(.025)
            else:raise RuntimeError("no queue readback for the open connection")
            write(out/"queued.json",dict(request_id=rid,**queued))
            stream.close();await stream.wait_closed();stream=None
            for _ in range(80):
                after=await status()
                if after["waiting"]==after["active"]==0:break
                await asyncio.sleep(.05)
            else:raise RuntimeError("closed connection was retained in the queue")
            write(out/"after.json",after)
            check(queued["active"]==1 and before["selected"]==queued["selected"]==after["selected"]
                  and before["unknown"]==after["unknown"],"request was forwarded, lost, or left unresolved")
        finally:
            if stream is not None:
                stream.close()
                await stream.wait_closed()
            try:
                if scaled is not None:
                    up=await scaled
                    write(out/"scale-up.json",up)
                    down=await asyncio.to_thread(operator.scale,False)
                    write(out/"scale-down.json",down)
            finally:
                await asyncio.to_thread(placement.release)
        started=time.monotonic()
        response=await chat(client,cfg["request_endpoint"],cfg["traffic_model"],"request",0,started,0,out/"restored.jsonl")
        check(response["outcome"]=="ok","subsequent generation incomplete")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--study",type=Path,required=True)
    asyncio.run(exercise(p.parse_args().study))
