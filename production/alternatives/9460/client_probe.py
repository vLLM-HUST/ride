"""Probe an authorized Coder port forward and preserve actual OpenAI responses."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
import urllib.request
import uuid


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--base", default="http://127.0.0.1:19460/myc-ride-9460-qwen/v1")
    parser.add_argument("--model", default="qwen-0.5b", help="Exact model ID advertised by the application")
    args=parser.parse_args()
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(args.base+"/models",timeout=15) as response:
        catalog=json.load(response)
    name=args.model
    if name not in {m["id"] for m in catalog["data"]}:
        raise ValueError("Expected model missing from catalog")
    rid="ride9460-client-"+uuid.uuid4().hex
    body=dict(model=name,temperature=0,max_tokens=20,messages=[dict(role="user",content="只用中文回答：中国的首都是哪个城市？")])
    req=urllib.request.Request(args.base+"/chat/completions",data=json.dumps(body).encode(),
                               headers={"Content-Type":"application/json","X-Request-Id":rid})
    start=time.monotonic()
    with opener.open(req,timeout=None) as response:
        answer=json.load(response)
    elapsed=time.monotonic()-start
    text=answer["choices"][0]["message"]["content"]
    if answer["model"]!=name or not text.strip() or answer["usage"]["completion_tokens"]<=0:
        raise ValueError("Missing generated text or token count")
    rec=dict(utc=datetime.now(timezone.utc).isoformat(),base=args.base,request_id=rid,catalog=catalog,
             request=body,response=answer,elapsed_seconds=elapsed,scope="single operator model reachability probe")
    with args.output.open("x") as f:json.dump(rec,f,indent=2,ensure_ascii=False);f.write("\n")
    print(text,answer["usage"])


if __name__=="__main__":
    main()
