"""Optional single-turn admission inside the managed request-throttling process."""
import argparse
import asyncio
import json
from pathlib import Path
import time
import uuid
from .sdk.admission import Admission


def validated(config):
    if not isinstance(config, dict) or set(config) != {'model', 'tokenizer', 'slots', 'policy'}:
        raise ValueError('Specify model, tokenizer, slots and policy')
    if not all(isinstance(config[k], str) and config[k] for k in ('model', 'tokenizer')):
        raise ValueError('Explicit local model and tokenizer required')
    if not Path(config['tokenizer']).is_absolute():
        raise ValueError('Tokenizer must be an absolute local path')
    Admission(config['policy'], slots=config['slots'])
    return config


def eligible(body, headers, model):
    if not isinstance(body, dict) or body.get('model') != model:
        return False
    if any(h in headers for h in ('x-session-id', 'x-program-id')):
        return False
    if not body.keys() <= {'model', 'messages', 'stream', 'stream_options',
                           'temperature', 'max_tokens', 'max_completion_tokens', 'top_p', 'seed'}:
        return False
    messages = body.get('messages')
    return (isinstance(messages, list) and len(messages) == 1
            and isinstance(messages[0], dict) and set(messages[0]) == {'role', 'content'}
            and messages[0]['role'] == 'user' and isinstance(messages[0]['content'], str))


def install(app, config, count):
    from starlette.requests import Request
    cfg = validated(config)
    gate = Admission(cfg['policy'], slots=cfg['slots'])
    route, = [r for r in app.routes if r.path == '/v1/chat/completions' and 'POST' in r.methods]
    original = route.app
    app.state.runtime_identity['admission'] = cfg
    app.state.ride_admission = gate

    async def admitted(scope, receive, send):
        request = Request(scope, receive)
        start = time.monotonic()
        raw = await request.body()
        sent = False

        async def replay():
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {'type': 'http.request', 'body': raw, 'more_body': False}

        try:
            body = json.loads(raw)
        except (ValueError, RecursionError):
            return await original(scope, replay, send)
        if not eligible(body, request.headers, cfg['model']):
            return await original(scope, replay, send)
        try:
            size = await asyncio.to_thread(count, body['messages'])
        except (ValueError, TypeError, KeyError):
            return await original(scope, replay, send)
        ident = uuid.uuid4().hex
        queued = time.monotonic()
        # Request.body consumed the last http.request. Watch for a disconnect
        # only until grant, then give exclusive ownership back to the streamer.
        watcher = asyncio.create_task(receive())
        entry = asyncio.create_task(gate.enter(ident, size))
        try:
            await asyncio.wait((watcher, entry), return_when=asyncio.FIRST_COMPLETED)
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            if not watcher.cancelled() and watcher.result()['type'] == 'http.disconnect':
                return
            revision = await entry
            grant = time.monotonic()

            async def stamped(event):
                if event['type'] == 'http.response.start':
                    headers = [(k, v) for k, v in event.get('headers', [])
                               if not k.lower().startswith(b'x-ride-')]
                    for key, value in [('revision', revision), ('lease', ident), ('input', size),
                                       ('wait-us', round((grant-queued)*1e6)),
                                       ('prepare-us', round((queued-start)*1e6))]:
                        headers.append((('x-ride-'+key).encode(), str(value).encode()))
                    event = dict(event, headers=headers)
                await send(event)

            # Await ASGI completion (including the final streaming body), not response creation.
            await original(scope, replay, stamped)

        finally:
            watcher.cancel()
            entry.cancel()
            await asyncio.gather(watcher, entry, return_exceptions=True)
            if ident in gate.active:
                gate.leave(ident)

    route.app = admitted
    return app


def main():
    import uvicorn
    from transformers import AutoTokenizer
    from thunderagent_controller_mod.upstream.application import create_application
    parser = argparse.ArgumentParser()
    for name in ('endpoint', 'listen', 'transport', 'admission'):
        parser.add_argument('--'+name, required=True)
    args = parser.parse_args()
    cfg = validated(json.loads(args.admission))
    tok = AutoTokenizer.from_pretrained(cfg['tokenizer'], local_files_only=True, trust_remote_code=False)

    def count(messages):
        return len(tok.apply_chat_template(messages, tokenize=True, add_generation_prompt=True,
                                           return_dict=False, enable_thinking=False))

    app = create_application(args.endpoint, scheduling_enabled=True, transport_mode=args.transport)
    host, port = args.listen.rsplit(':', 1)
    uvicorn.run(install(app, cfg, count), host=host, port=int(port))


if __name__ == '__main__':
    main()
