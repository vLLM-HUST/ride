"""Generate open-loop arrivals or replay them against a real OpenAI chat endpoint."""
import argparse
import asyncio
import hashlib
import json
import math
from pathlib import Path
import random
import time


def write_line(file, value):
    file.write(json.dumps(value, ensure_ascii=False) + "\n")
    file.flush()


def trace(args):
    if not 0 <= args.chat_fraction <= 1 or not math.isfinite(args.rate) or any(value <= 0 for value in (args.count, args.rate, args.rounds, args.output, args.prompt, args.growth)) or min(args.act) < 0:
        raise ValueError("Positive workload sizes and nonnegative Act required")
    rng = random.Random(args.seed)
    arrival = 0.
    with args.trace.open("x") as file:
        for index in range(args.count):
            is_chat = args.chat_fraction == 1 or (args.chat_fraction > 0 and rng.random() < args.chat_fraction)
            rounds = 1 if is_chat else args.rounds
            write_line(file, dict(kind="chat" if is_chat else "program", rewrite_prefix=args.rewrite_prefix, program_id=f"p{args.seed}-{index}", offset=arrival, rounds=rounds,
                                  initial=args.chat_prompt if is_chat else args.prompt, growth=args.growth, output=args.output, seed=rng.getrandbits(64),
                                  act=[rng.choice(args.act) for _ in range(rounds-1)]))
            arrival += rng.expovariate(args.rate)


def content(tokenizer, rng, length):
    # Independent text per program. The API usage is authoritative after applying its chat template.
    words = []
    while len(words) < length:
        words.append(f"{rng.getrandbits(32):08x}")
    ids = tokenizer.encode(" ".join(words), add_special_tokens=False)
    return tokenizer.decode(ids[:length], skip_special_tokens=True)


async def replay(args):
    import httpx
    from transformers import AutoTokenizer
    tokenizer = AutoTokenizer.from_pretrained(args.tokenizer, local_files_only=True)
    if args.frozen_trace_sha256 and hashlib.sha256(args.trace.read_bytes()).hexdigest() != args.frozen_trace_sha256:
        raise ValueError("Frozen trace SHA-256 mismatch")
    rows = [json.loads(s) for s in args.trace.read_text().splitlines()]
    if not rows or len({r["program_id"] for r in rows}) != len(rows):
        raise ValueError("Nonempty trace with unique programs required")
    if args.arrival <= max(row["offset"] for row in rows) or min(args.drain, args.deadline) <= 0:
        raise ValueError("Every arrival must fall in the frozen arrival window")
    # Prepare client work before the measurement clock starts.
    inputs = {}
    for row in rows:
        rng = random.Random(row["seed"])
        inputs[row["program_id"]] = [content(tokenizer, rng, row["initial"] + i*(row["growth"]+row["output"]) if row.get("rewrite_prefix") else (row["initial"] if i == 0 else row["growth"]))
                                     for i in range(row["rounds"])]
    args.out.mkdir(parents=True, exist_ok=False)
    start = time.monotonic()
    def elapsed():
        return time.monotonic()-start
    metadata = dict(trace_sha256=hashlib.sha256(args.trace.read_bytes()).hexdigest(),
                    model=args.model, arrival_seconds=args.arrival, drain_seconds=args.drain,
                    deadline=args.deadline, scheduled_programs=len(rows), started_unix=time.time(),
                    release_programs=args.release_programs, streaming=True, business_timeout=-1, mode=("paired-substudy" if args.frozen_trace_sha256 else "calibration"), tokenizer=str(args.tokenizer))
    (args.out/"run.json").write_text(json.dumps(metadata, indent=2))
    with (args.out/"requests.jsonl").open("x") as requests, (args.out/"programs.jsonl").open("x") as programs:
        async with httpx.AsyncClient(timeout=None, limits=httpx.Limits(max_connections=None)) as client:
            async def program(row):
                pid = row["program_id"]
                history = []
                release = None
                submitted = False
                completed = 0
                outcome = "error"
                error = None
                try:
                    await asyncio.sleep(max(0., row["offset"]-elapsed()))
                    for i, prompt in enumerate(inputs[pid]):
                        if row.get("rewrite_prefix"):
                            history = []
                        history.append(dict(role="user", content=prompt))
                        request_id = f"{pid}-{i}"
                        record = dict(request_id=request_id, program_id=pid, round=i, arrival=elapsed(),
                                      queued=None, dispatch=None, replica_id=None, first_token=None,
                                      last_token=None, input_tokens=None, output_tokens=None, cached_tokens=None)
                        # The proxy may issue a new upstream request ID. Keep exactly
                        # what came back, including partial streams and HTTP failures.
                        record.update(http_status=None,response_request_id=None,response_id=None,
                                      response_id_changed=False,finish_reason=None,saw_done=False,saw_usage=False)
                        record["messages_sha256"] = hashlib.sha256(json.dumps(history,ensure_ascii=False).encode()).hexdigest()
                        identity = {} if row.get("kind")=="chat" else dict(program_id=pid,is_last_step=i+1==row["rounds"])
                        chunks = []
                        done = False
                        try:
                            submitted = True
                            async with client.stream("POST",args.base_url.rstrip("/")+"/v1/chat/completions",
                                    headers={"X-Request-ID":request_id},json=dict(model=args.model,messages=history,
                                    stream=True,stream_options={"include_usage":True},temperature=0,
                                    **identity,max_tokens=row["output"])) as response:
                                record["http_status"]=response.status_code
                                record["response_request_id"]=response.headers.get("x-request-id")
                                response.raise_for_status()
                                async for line in response.aiter_lines():
                                    if not line.startswith("data:"):
                                        continue
                                    data = line[5:].strip()
                                    if data == "[DONE]":
                                        done=True
                                        record["saw_done"]=True
                                        break
                                    event=json.loads(data)
                                    if (event_id:=event.get("id")) is not None:
                                        if record["response_id"] is None:record["response_id"]=event_id
                                        elif record["response_id"]!=event_id:record["response_id_changed"]=True
                                    if event.get("usage") is not None:record["saw_usage"]=True
                                    if event.get("model") != args.model:
                                        raise ValueError("Unexpected model")
                                    for choice in event.get("choices",[]):
                                        if choice.get("finish_reason") is not None:
                                            record["finish_reason"]=choice["finish_reason"]
                                        piece=choice.get("delta",{}).get("content")
                                        if piece:
                                            chunks.append(piece)
                                            now=elapsed()
                                            if record["first_token"] is None:
                                                record["first_token"]=now
                                            record["last_token"]=now
                                    if usage:=event.get("usage"):
                                        record.update(input_tokens=usage["prompt_tokens"],output_tokens=usage["completion_tokens"],
                                                      cached_tokens=(usage.get("prompt_tokens_details") or {}).get("cached_tokens"))
                            if not done or not chunks or not record["output_tokens"]:
                                raise ValueError("Missing output, usage or stream terminator")
                            record["output_text"]="".join(chunks)
                            record["outcome"]="ok"
                        finally:
                            record.setdefault("outcome","incomplete")
                            write_line(requests, record)
                        history.append(dict(role="assistant",content="".join(chunks)))
                        completed+=1
                        if i < len(row["act"]):
                            await asyncio.sleep(row["act"][i])
                    outcome="completed"
                except asyncio.CancelledError:
                    outcome="window_expired"
                    raise
                except Exception as exc:
                    error=type(exc).__name__+": "+str(exc)[:240]
                finally:
                    if args.release_programs and row["kind"] == "program" and submitted:
                        try:
                            reply = await client.post(args.base_url.rstrip("/") + "/programs/release", json={"program_id": pid})
                            reply.raise_for_status()
                            release = reply.json()
                            if release.get("program_id") != pid or release.get("released") is not True:
                                raise ValueError("Release acknowledgement differs from program")
                        except Exception as exc:
                            error = (error or "") + " release: " + str(exc)[:160]
                            if outcome == "completed": outcome = "error"
                    terminal=elapsed()
                    write_line(programs,dict(program_id=pid,kind=row.get("kind","program"),release=release,arrived_at=row["offset"],admitted_at=None,
                                             terminal_at=terminal,rounds_expected=row["rounds"],rounds_done=completed,
                                             outcome=outcome,error=error,deadline_met=outcome=="completed" and
                                             terminal-row["offset"]<=args.deadline))
            tasks=[asyncio.create_task(program(r)) for r in rows]
            _, pending=await asyncio.wait(tasks,timeout=max(0.,args.arrival+args.drain-elapsed()))
            for task in pending:
                task.cancel()
            outcomes = await asyncio.gather(*tasks, return_exceptions=True)
            for value in outcomes:
                if isinstance(value, BaseException) and not isinstance(value, asyncio.CancelledError):
                    raise value
    results=[json.loads(s) for s in (args.out/"programs.jsonl").read_text().splitlines()]
    if len(results)!=len(rows):
        raise RuntimeError("Program denominator mismatch")
    for kind in sorted({r["kind"] for r in results}):
        subset = [r for r in results if r["kind"]==kind]
        print(json.dumps(dict(kind=kind,arrived=len(subset),completed=sum(r["outcome"]=="completed" for r in subset),
                              deadline_goodput=sum(r["deadline_met"] for r in subset)/(args.arrival+args.drain))))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    subs=parser.add_subparsers(dest="mode",required=True)
    gen=subs.add_parser("trace")
    gen.add_argument("--trace",type=Path,required=True)
    for key,typ,default in (("seed",int,42),("count",int,8),("rate",float,1.),("rounds",int,8),
                            ("prompt",int,4096),("growth",int,512),("output",int,128)):
        gen.add_argument("--"+key,type=typ,default=default)
    gen.add_argument("--chat-fraction",type=float,default=0.)
    gen.add_argument("--chat-prompt",type=int,default=512)
    gen.add_argument("--rewrite-prefix",action="store_true")
    gen.add_argument("--act",type=float,nargs="+",default=[2.])
    run=subs.add_parser("calibrate")
    for key,typ in (("trace",Path),("out",Path),("base-url",str),("model",str),("tokenizer",str),
                    ("arrival",float),("drain",float),("deadline",float)):
        run.add_argument("--"+key,type=typ,required=True)
    run.add_argument("--frozen-trace-sha256",help="Verify the preregistered trace for a paired measurement")
    run.add_argument("--release-programs",action="store_true",help="Release completed programs using the ThunderAgent lifecycle API")
    args=parser.parse_args()
    if args.mode=="trace":
        trace(args)
    else:
        asyncio.run(replay(args))
