import asyncio
import json
import time

import httpx
from replica_handoff import chat


def test_terminal_frame_and_real_token_usage_required(tmp_path):
    async def run():
        for outcome, lines in (
            ("ok", ['{"choices":[{"delta":{"content":"hi"}}]}','{"choices":[],"usage":{"completion_tokens":1}}','[DONE]']),
            ("error", ['{"choices":[{"delta":{"content":"hi"}}]}','[DONE]']),
            ("error", ['{"choices":[{"delta":{"content":"hi"}}]}','{"choices":[],"usage":{"completion_tokens":1}}}']),
        ):
            body = "".join("data: "+line+"\n\n" for line in lines)
            def response(request):
                assert request.headers["X-Request-ID"]=="handoff-native-0"
                return httpx.Response(200,text=body)
            async with httpx.AsyncClient(transport=httpx.MockTransport(response),timeout=None) as client:
                record=await chat(client,"http://local","model","native",0,time.monotonic(),0,tmp_path/"requests.jsonl")
            assert record["outcome"]==outcome
    asyncio.run(run())
    assert len([json.loads(row) for row in (tmp_path/"requests.jsonl").read_text().splitlines()])==3
