"""Real loopback client against a locked Request wheel and a deterministic HTTPX upstream (CPU diagnostic)."""
import argparse
import asyncio
import json
from pathlib import Path
import socket
import sys
import tempfile
import zipfile

async def probe(wheel,mode,rounds,tmp):
    import httpx,uvicorn
    from ThunderAgent.backend.vllm_metrics import VLLMCacheConfig
    from thunderagent_controller_mod.ride_managed import create_managed_application
    class Ride:
        def get(self,path):return {"job_id":"job-a","ready":True,"job_status":"RUNNING","endpoint":"http://a.invalid"}
    token="fixture-token-at-least-32-characters-here"
    cfg=dict(schema="ride.controller/v1",id="cpu-release-probe",role="requests",endpoint="http://requests.invalid:9000",
             state_file=str(tmp/"requests.sqlite"),_sha256="fixture",control_token_env="FIXTURE_TOKEN",ride_endpoint="http://ride.invalid",
             model_services={"a":{"endpoint":"http://a.invalid"}},scheduler_interval_seconds=5,metrics_interval_seconds=5)
    app=create_managed_application(cfg,token,ride=Ride());router=app.state.upstream_router
    unblock=asyncio.Event()
    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"choices":[{"delta":{"content":"fixture"}}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}\n\n'
            yield b'data: [DONE]\n\n'
            await unblock.wait()
    await router.client.aclose()
    router.client=httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(200,stream=Body(),
                      headers={"content-type":"text/event-stream"})),timeout=None)
    for b in router.backends.values():
        b.metrics_client.healthy=True;b.metrics_client.cache_config=VLLMCacheConfig(block_size=16,num_gpu_blocks=128)
    outcomes=[]
    relay_server=None; delayed=[]
    hold_http_open=mode=="before-close"
    with socket.socket() as ln:
        ln.bind(("127.0.0.1",0));ln.listen()
        server=uvicorn.Server(uvicorn.Config(app,lifespan="off",log_level="error"));task=asyncio.create_task(server.serve(sockets=[ln]))
        try:
            async with asyncio.timeout(30):
                while not server.started:await asyncio.sleep(.01)
                origin=f"http://127.0.0.1:{ln.getsockname()[1]}"
                stream_origin=origin
                if mode=="after-close-deferred-fin":
                    async def relay(reader,writer):
                        drain_fin=asyncio.Event();delayed.append(drain_fin)
                        upstream,backend=await asyncio.open_connection("127.0.0.1",ln.getsockname()[1])
                        async def pipe(source,destination):
                            while chunk:=await source.read(65536):
                                destination.write(chunk);await destination.drain()
                        responses=asyncio.create_task(pipe(upstream,writer))
                        try:
                            await pipe(reader,backend)
                            await drain_fin.wait()
                        finally:
                            backend.close();writer.close();responses.cancel()
                            await asyncio.gather(responses,return_exceptions=True)
                    relay_server=await asyncio.start_server(relay,"127.0.0.1",0)
                    stream_origin=f"http://127.0.0.1:{relay_server.sockets[0].getsockname()[1]}"
                async with httpx.AsyncClient(base_url=origin,timeout=None,trust_env=False) as client:
                    res=await client.post("/control/activate",headers={"Authorization":"Bearer "+token},json={"replica":"a","job_id":"job-a","endpoint":"http://a.invalid"})
                    res.raise_for_status()
                    for i in range(rounds):
                        pid="p"+str(i)
                        async with client.stream("POST",stream_origin+"/v1/chat/completions",json={"messages":[{"role":"user","content":"hi"}],"stream":True,"program_id":pid,"is_last_step":True}) as stream:
                            stream.raise_for_status()
                            async for line in stream.aiter_lines():
                                if line=="data: [DONE]":break
                            else:raise ValueError("no upstream terminator")
                            if hold_http_open:ack=await client.post("/programs/release",json={"program_id":pid})
                        if not hold_http_open:ack=await client.post("/programs/release",json={"program_id":pid})
                        if mode=="after-close-deferred-fin":delayed[-1].set()
                        status=(await client.get("/status")).json()
                        outcomes.append(dict(http=ack.status_code,body=ack.json(),unknown=status["unknown_requests"]))
                        while (await client.get("/status")).json()["active_requests"]:await asyncio.sleep(.001)
                        if ack.status_code!=200:
                            retry=await client.post("/programs/release",json={"program_id":pid})
                            outcomes[-1]["after_inflight_zero"]=dict(http=retry.status_code,body=retry.json())
        finally:
            for event in delayed:event.set()
            if relay_server:relay_server.close();await relay_server.wait_closed()
            unblock.set();server.should_exit=True;await task
            await router.client.aclose();app.state.membership.close()
    return outcomes

if __name__=="__main__":
    ap=argparse.ArgumentParser();ap.add_argument("wheel",type=Path);ap.add_argument("mode",choices=["before-close","after-close","after-close-deferred-fin"]);ap.add_argument("--rounds",type=int,default=5);a=ap.parse_args()
    import hashlib
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);layer=root/"site";zipfile.ZipFile(a.wheel).extractall(layer);sys.path.insert(0,str(layer))
        print("RESULT "+json.dumps(dict(wheel=a.wheel.name,sha256=hashlib.sha256(a.wheel.read_bytes()).hexdigest(),
                    mode=a.mode,outcomes=asyncio.run(probe(a.wheel,a.mode,a.rounds,root)))))
