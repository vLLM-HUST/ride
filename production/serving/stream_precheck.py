"""Separate qualification windows for OpenAI termination, conservative cancellation and Program drain."""
import asyncio
import json
from pathlib import Path
import sqlite3

from hooks import wait_until
from measure import check,digest,write

WHEEL="dd4f1bc0aab1b70a9d0a557613ddbc054d38fc322321f8555c5055a45d13f2e1"
HASHES={"requests.py":"d87ce99b8e724b61e2e07f4a099498db5ff61264a70064349c2d7de79064be1b",
        "sse_terminal.py":"a0fa98e25c33f2989c786d682a07e1621c6a3ace2e1b77d5692f28d7a59cc89b"}


HANDOFF_WHEEL="a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0"
TRACE_WHEEL="3f0983558847059fbb4156ff06d1c3a86aa590f6775f3249cab8ab8483fa7234"
HANDOFF_MODULE="7b5fa31a548369535eeec2bea0994055c16198bf855cbfbb23e7da7a28967ecf"
STREAM_CANDIDATES={
    WHEEL: HASHES,
    HANDOFF_WHEEL: dict(HASHES, **{
        "requests.py": "02d7e040279b4ab517a720f70e715892e69b766c89de9518b036f920e0dc7015",
        "stateless_routing.py": "9404ce27120acac0faa72b39f7c4e70814a46a5be0017db19d7538d6d139d1dd",
        "ride_membership.py": "96270c75f7f7c78a0700d5b24c3969546b96a4446b6f6f8bba43b059e7be37e1",
    }),
}

STREAM_CANDIDATES[TRACE_WHEEL]=dict(STREAM_CANDIDATES[HANDOFF_WHEEL], **{
    "requests.py":"ec10af5ebf6b2c8e14bd6267a6ab42b5cec36855801e4019c44cf68d3b042547",
    "identity.py":"5d97128d258b494bbce9564eb93bc5d7e13f61c56fc970c532e64483d2ea83bb",
    "request_id.py":"a37ba97cfd942a6d4901c1ab82e63413248db8c9e73ffcad9abea111fe011004",
    "upstream.py":"210b17a0c369f0d60862b2b785b3b3772a875d3b4d53bef52b55fa658eb4d111",
})



def accounting(peer,path,expected):
    with sqlite3.connect(Path(path).as_uri()+"?mode=ro",uri=True) as db:
        state,=[v for (data,) in db.execute("select value from metadata") if data.startswith("{")
                and "unknown_requests" in (v:=json.loads(data))]
    live=peer.get("/status")
    if state["inflight"] or live["active_requests"]:return None
    check(state["unknown_requests"]==live["unknown_requests"]==expected,"stream uncertainty differs in journal or HTTP state")
    return dict(sqlite_unknown=state["unknown_requests"],live_unknown=live["unknown_requests"],inflight=live["active_requests"])


async def turn(client,url,model,messages,*,program=None,last=False,cut=False,first_token=None):
    args={"program_id":program,"is_last_step":last} if program else {}
    body=dict(model=model,messages=messages,temperature=0,stream=True,stream_options={"include_usage":True},max_tokens=256,**args)
    done=False;parts=[];usage=None;request_id=None
    async with client.stream("POST",url+"/v1/chat/completions",json=body) as res:
        res.raise_for_status()
        async for line in res.aiter_lines():
            if not line.startswith("data:"):continue
            data=line[5:].strip()
            if data=="[DONE]":done=True;break
            frame=json.loads(data)
            check(frame.get("model")==model,"wrong streamed model")
            request_id=frame["id"]
            if frame.get("usage"):usage=frame["usage"]
            text="".join(choice.get("delta",{}).get("content") or "" for choice in frame.get("choices",[]))
            if text:
                parts.append(text)
                if len(parts)==1 and first_token:await first_token()
                if cut:break
    check(request_id and parts and done!=cut,"stream ended at an unexpected boundary")
    if not cut:check(usage and min(usage["prompt_tokens"],usage["completion_tokens"])>0,"real generation usage missing")
    return dict(id=request_id,text="".join(parts),terminal_received=done,usage=usage)


async def drain_program(c,peer,state,cfg,name):
    from ride.sdk import make_action
    import httpx
    target=cfg["model_resource"];program=name+"-drain";snapshots={}
    async def begin():
        before=await asyncio.to_thread(state.observe_instance,target)
        check(before["state"]["phase"]=="active" and before["observations"]["inflight_requests"]>0 and
              before["observations"]["remaining_programs"]>0,"first stream no longer in flight")
        intent=make_action(before,"drain",dict(replica=target,job_id=cfg["model_job"]),operation_id=program,actor_id=cfg["writer"])
        ack=await asyncio.to_thread(state.apply,intent)
        during=await asyncio.to_thread(state.observe_instance,target)
        check(during["state"]["phase"]=="draining" and not during["observations"]["drained"],"Program drain barrier not held")
        snapshots.update(before=before,drain=ack,during=during)
    messages=[dict(role="user",content="List numbers one through one hundred, each on its own line.")]
    async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
        first=await turn(client,c["endpoint"],cfg["traffic_model"],messages,program=program,first_token=begin)
        messages.extend([dict(role="assistant",content=first["text"]),dict(role="user",content="Name the first number.")])
        second=await turn(client,c["endpoint"],cfg["traffic_model"],messages,program=program,last=True)
        res=await client.post(c["endpoint"]+"/programs/release",json=dict(program_id=program))
        res.raise_for_status();release=res.json()
    check(release["released"] is True and release["program_id"]==program,"Program release missing")
    def drained():
        snap=state.observe_instance(target)
        return snap if snap["observations"]["drained"] else None
    after=await asyncio.to_thread(wait_until,drained,20)
    journal=await asyncio.to_thread(accounting,peer,c["state_file"],0)
    check(journal,"normal Program did not clear in-flight state")
    return dict(program=program,turns=[first,second],release=release,after=after,journal=journal,**snapshots)


def early_close(runtime,work,request,spec,cfg,metrics,stream_hashes):
    from ride.sdk import PeerClient,StateClient,make_action
    from request_precheck import valid_observation
    import httpx
    target=cfg["model_resource"];name=cfg["operation_prefix"]+"-precheck-cancel"
    c=dict(request,id=name,state_file=str(work/(name+".sqlite")))
    path=work/(name+".json");write(path,c)
    owned=dict(spec,id=name,configuration=str(path),configuration_sha256=digest(path));op=name+"-start"
    write(work/"precheck-cancel-intent.json",dict(operation_id=op,spec=owned))
    job=runtime.controllers.start(name,owned,expected_job_id=None,operation_id=op)["job_id"]
    write(work/"precheck-cancel-job.json",dict(job_id=job,id=name))
    try:
        def live():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==job and row["job_status"] not in ("FAILED","STOPPED","SUCCEEDED"),"cancel fixture Job failed")
            return row.get("ready")
        wait_until(live,120)
        peer=PeerClient(c["endpoint"],token=Path(c["control_token_file"]).read_text().strip(),timeout=8)
        ident=peer.get("/identity")
        check(ident["id"]==name and ident["configuration_sha256"]==owned["configuration_sha256"] and
              all(ident["source_sha256"].get("ride_managed_original.py" if n=="upstream.py" else n)==h for n,h in stream_hashes.items()),"wrong cancellation fixture")
        state=StateClient(peer);before=state.observe_instance(target)
        check(before["state"]["phase"]=="inactive" and accounting(peer,c["state_file"],0),"cancellation fixture must have a fresh journal")
        ack=state.apply(make_action(before,"activate",dict(replica=target,job_id=cfg["model_job"],endpoint=cfg["model_endpoint"]),
                                   operation_id=name+"-activate",actor_id=cfg["writer"]))
        wait_until(lambda:valid_observation(peer.get("/status"),target,metrics),90)
        async def cancel():
            async with httpx.AsyncClient(timeout=None,trust_env=False) as client:
                return await turn(client,c["endpoint"],cfg["traffic_model"],
                                  [dict(role="user",content="Print numbers from one to one hundred, one per line.")],cut=True)
        trials=asyncio.run(asyncio.wait_for(release_order(c,cfg,name),180))
        write(work/"precheck-release-order.json",dict(job=job,trials=trials))
        result=asyncio.run(asyncio.wait_for(cancel(),180))
        journal=wait_until(lambda:accounting(peer,c["state_file"],1),20)
        write(work/"precheck-cancel-result.json",dict(job=job,action=ack,first_chunk=result,journal=journal))
        check(all(t["http"]==200 and t["body"].get("released") is True and t["body"].get("program_id")==t["program"]
                  for t in trials),"Program release raced with confirmed terminal delivery; preserve each failure")
    finally:
        runtime.controllers.stop(name,expected_job_id=job)
        def stopped():
            row=runtime.controllers.describe(name)
            check(row["job_id"]==job,"cancel fixture replaced")
            return row if row["job_status"] in ("FAILED","STOPPED","SUCCEEDED") else None
        row=wait_until(stopped,120)
        write(work/"precheck-cancel-removed.json",{k:row[k] for k in ("id","job_id","job_status")})
        check(row["job_status"]=="STOPPED","cancel fixture did not stop")


async def release_order(c,cfg,name,rounds=5):
    """Delay the stream connection's FIN; POST release on a separate real connection."""
    import httpx
    from urllib.parse import urlsplit
    upstream=urlsplit(c["endpoint"])
    check(upstream.hostname=="127.0.0.1" and upstream.port,"private Request route required")
    out=[]
    for number in range(rounds):
        pid=f"{name}-order-{number}"
        fin=asyncio.Event();allow_fin=asyncio.Event();ended=asyncio.Event()
        async def relay(client_read,client_write):
            server_read,server_write=await asyncio.open_connection(upstream.hostname,upstream.port)
            async def pipe(source,destination):
                while chunk:=await source.read(65536):
                    destination.write(chunk);await destination.drain()
            reply=asyncio.create_task(pipe(server_read,client_write))
            try:
                await pipe(client_read,server_write)
                fin.set()
                await allow_fin.wait()
            finally:
                server_write.close();client_write.close();reply.cancel()
                await asyncio.gather(reply,return_exceptions=True)
                ended.set()
        listener=await asyncio.start_server(relay,"127.0.0.1",0)
        try:
            url=f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
            async with httpx.AsyncClient(timeout=None,trust_env=False) as streaming:
                generated=await turn(streaming,url,cfg["traffic_model"],[dict(role="user",content="Name a planet.")],program=pid,last=True)
            await fin.wait()
            async with httpx.AsyncClient(timeout=None,trust_env=False) as control:
                release=await control.post(c["endpoint"]+"/programs/release",json={"program_id":pid})
                out.append(dict(program=pid,generated=generated,stream_locally_closed=fin.is_set(),
                                disconnect_forwarded=allow_fin.is_set(),http=release.status_code,body=release.json()))
        finally:
            allow_fin.set();listener.close();await listener.wait_closed()
            if fin.is_set():await ended.wait()
    return out
