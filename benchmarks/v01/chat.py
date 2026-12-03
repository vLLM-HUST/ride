"""Replay a frozen open-loop ordinary chat workload against one fixed endpoint."""
import asyncio
import hashlib
import json
import random
import time
from collections.abc import Mapping
from pathlib import Path

import httpx
from transformers import AutoTokenizer


def prompts(tokenizer, seed, count):
    result=[]
    for i in range(count):
        rng=random.Random(seed+i)
        content=" ".join(str(rng.randrange(1000)) for _ in range(600))
        words=tokenizer.encode(content,add_special_tokens=False)
        length=475
        for _ in range(10):
            messages=[{"role":"user","content":tokenizer.decode(words[:length])}]
            encoded=tokenizer.apply_chat_template(messages,tokenize=True,add_generation_prompt=True)
            actual=len(encoded["input_ids"] if isinstance(encoded,Mapping) else encoded)
            if actual==512:break
            length+=512-actual
        if actual!=512:raise ValueError("could not build 512-token template")
        result.append(messages)
    return result


async def replay(base, model_path, trace, dest):
    config=json.loads(trace.read_bytes())
    offsets=config["offsets"]
    inputs=prompts(AutoTokenizer.from_pretrained(model_path,local_files_only=True),config["seed"],len(offsets))
    dest.mkdir(exist_ok=False,parents=True)
    start=time.monotonic()
    with (dest/"requests.jsonl").open("x") as log:
        async with httpx.AsyncClient(timeout=None,limits=httpx.Limits(max_connections=None)) as client:
            async def one(i):
                at=offsets[i]
                await asyncio.sleep(max(0,at-(time.monotonic()-start)))
                rid=f'mb0-{config["seed"]}-{i}'
                row=dict(id=rid,offset=at,dispatch=time.monotonic()-start,outcome="error",first=None)
                body=dict(model="qwen",messages=inputs[i],temperature=0,max_tokens=128,ignore_eos=True,stream=config["stream"])
                try:
                    if body["stream"]:
                        body["stream_options"]={"include_usage":True}
                        parts=[]
                        done=False
                        async with client.stream("POST",base+"/v1/chat/completions",headers={"x-request-id":rid},json=body) as r:
                            r.raise_for_status()
                            async for line in r.aiter_lines():
                                if not line.startswith("data:"):continue
                                data=line[5:].strip()
                                if data=="[DONE]":
                                    done=True
                                    break
                                ev=json.loads(data)
                                if ev["model"]!="qwen":raise ValueError("model identity")
                                for ch in ev.get("choices",[]):
                                    if text:=ch["delta"].get("content"):
                                        if not parts:row["first"]=time.monotonic()-start
                                        parts.append(text)
                                if ev.get("usage"):row["usage"]=ev["usage"]
                        if not done or not parts:raise ValueError("incomplete stream")
                        output="".join(parts)
                    else:
                        r=await client.post(base+"/v1/chat/completions",headers={"x-request-id":rid},json=body)
                        r.raise_for_status()
                        ev=r.json()
                        if ev["model"]!="qwen":raise ValueError("model identity")
                        output=ev["choices"][0]["message"]["content"]
                        row["usage"]=ev["usage"]
                    if not output or row["usage"]["completion_tokens"]!=128:raise ValueError("output budget")
                    row.update(outcome="ok",output_sha256=hashlib.sha256(output.encode()).hexdigest())
                except Exception as exc:row["error"]=str(exc)[:300]
                finally:
                    row["end"]=time.monotonic()-start
                    log.write(json.dumps(row)+"\n")
                    log.flush()
            tasks=[asyncio.create_task(one(i)) for i in range(len(offsets))]
            _,pending=await asyncio.wait(tasks,timeout=config["window"])
            for t in pending:t.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
    records=[json.loads(s) for s in (dest/"requests.jsonl").read_text().splitlines()]
    result=dict(trace_sha256=hashlib.sha256(trace.read_bytes()).hexdigest(),started=len(records),arrivals=len(offsets),completed=sum(r["outcome"]=="ok" for r in records),last=max(r["end"] for r in records),config=config)
    (dest/"run.json").write_text(json.dumps(result,indent=2))
    print("CHAT_BATCH",json.dumps({k:v for k,v in result.items() if k!="config"}),flush=True)
    if len(records)!=len(offsets):raise RuntimeError("missing request entries")
