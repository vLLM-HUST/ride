import unittest
import shlex
from ride.registry import command


class Managed(unittest.TestCase):
    spec = dict(type='request-throttling', backend='http://127.0.0.1:1',
                endpoint='http://127.0.0.1:2')

    def test_optional(self):
        self.assertIn('thunderagent_controller_mod', command('controllers', self.spec))
        cfg = dict(model='q', tokenizer='/tmp/my model', slots=2, policy='short')
        cmd = shlex.split(command('controllers', dict(self.spec, admission=cfg)))
        self.assertIn('ride.managed_admission', cmd)
        for field, val in [('slots', 0), ('policy', 'bad'), ('tokenizer', 'repo')]:
            with self.assertRaises(ValueError):
                command('controllers', dict(self.spec, admission={**cfg, field:val}))

    def test_constraints(self):
        from ride.managed_admission import eligible
        q=dict(model='q',messages=[dict(role='user',content='hi')])
        self.assertTrue(eligible(q, {}, 'q'))
        for extra in [dict(program_id='x'), dict(extra_body={'program_id':'x'}),
                      dict(tools=[]),dict(messages=q['messages']*2),dict(model='other')]:
            self.assertFalse(eligible({**q,**extra}, {}, 'q'))
        self.assertFalse(eligible(q,{'x-session-id':'t'},'q'))


class Stream(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_in_queue(self):
        import asyncio
        import json
        from types import SimpleNamespace as Obj
        from importlib.util import find_spec
        if not find_spec('starlette'):
            self.skipTest('requires Controller dependencies')
        from ride.managed_admission import install
        dispatch = []
        hold = asyncio.Event()

        async def upstream(scope, receive, send):
            dispatch.append(scope['id'])
            self.assertTrue((await receive())['body'])
            await send(dict(type='http.response.start', status=200))
            await hold.wait()

        route = Obj(path='/v1/chat/completions', methods=['POST'], app=upstream)
        app = Obj(routes=[route], state=Obj(runtime_identity={}))
        install(app, dict(tokenizer='/tmp/t', slots=1, model='q', policy='short'), lambda m: 9)
        gate = app.state.ride_admission
        data = json.dumps(dict(model='q', messages=[dict(role='user', content='hi')])).encode()
        started = asyncio.Event()

        async def send(event):
            self.assertIn(b'x-ride-lease', dict(event['headers']))
            started.set()

        def launch(key, queue):
            queue.put_nowait(dict(type='http.request', body=data))
            return asyncio.create_task(route.app(dict(type='http', headers=[], id=key), queue.get, send))

        first = launch(1, asyncio.Queue())
        await asyncio.wait_for(started.wait(), 2)
        queue = asyncio.Queue()
        second = launch(2, queue)
        for _ in range(100):
            if gate.pending:
                break
            await asyncio.sleep(.005)
        self.assertTrue(gate.pending)
        queue.put_nowait(dict(type='http.disconnect'))
        await asyncio.sleep(.05)
        hold.set()
        await asyncio.gather(first, second)
        self.assertTrue(gate.idle)
        self.assertEqual(dispatch, [1])
