import asyncio
import unittest
from contextlib import AsyncExitStack

from examples.c24_admission import c24
from ride.sdk.streaming import StreamAdmission


SHORT = dict(model="qwen3.5-9b", stream=True, ignore_eos=True, max_tokens=256,
             temperature=0, chat_template_kwargs={"enable_thinking": False})


class TestStreaming(unittest.IsolatedAsyncioTestCase):
    def test_invalid(self):
        for limits in [(24, True, 8, 4), (4, 1, 5, 1), (8, 0, 2, 1),
                       (24, 9, 8, 4), (24, 4, 8, 0)]:
            with self.assertRaises(ValueError):
                a, b, c, d = limits
                StreamAdmission(limit=a, initial=b, maximum=c, step=d)
        with self.assertRaises(ValueError):
            c24(ramp="false")

    def test_no_implicit_or_mixed_activation(self):
        for options in ({}, dict(ramp=True, isolated=True), dict(ramp=True, templates=[SHORT]),
                        dict(isolated=True, templates=[SHORT])):
            self.assertEqual(c24(**options).policy, "fifo")
        trial = c24(ramp=True, isolated=True, templates=[SHORT])
        self.assertEqual(trial.policy, "short-output-trial")
        for change in [dict(max_tokens=8192), dict(max_completion_tokens=8192),
                       dict(ignore_eos=False), dict(stream=False), dict(model="intern-s2"),
                       dict(chat_template_kwargs={"enable_thinking": True})]:
            other = dict(SHORT, **change)
            self.assertEqual(c24(ramp=True, isolated=True, templates=[SHORT, other]).policy, "fifo")
            with self.assertRaises(ValueError):
                trial.stream("unexpected", other)
            self.assertTrue(trial.gate.idle)

    async def test_ramp_and_rollback(self):
        for ramp in (True, False):
            policy = c24(ramp=ramp, isolated=True, templates=[SHORT])
            async with AsyncExitStack() as stack:
                for i in range(24):
                    _, mark = await stack.enter_async_context(policy.stream(str(i), SHORT))
                    if i < 13 and ramp:
                        mark()
                        self.assertEqual(policy.gate.slots, i + 1 + min(11, i + 7))
                self.assertEqual(policy.peaks[0], 24)
                self.assertEqual(policy.peaks[1], 11 if ramp else 24)
            self.assertTrue(policy.gate.idle)
            self.assertEqual(policy.gate.slots, 6 if ramp else 24)

    async def test_queue_cancel_close_and_reuse(self):
        policy = StreamAdmission(limit=2, initial=1, maximum=1, step=1)
        starts = []

        async def stream(key):
            async with policy.stream(key):
                starts.append(key)

        async with policy.stream("a") as (_, mark):
            tasks = [asyncio.create_task(stream(x)) for x in ("b", "c", "d")]
            await asyncio.sleep(0)
            self.assertEqual(policy.gate.pending, ("b", "c", "d"))
            tasks[0].cancel()
            with self.assertRaises(asyncio.CancelledError):
                await tasks[0]
            mark()
            with self.assertRaises(ValueError):
                mark()
            await asyncio.wait_for(asyncio.gather(*tasks[1:]), 2)
            self.assertEqual(starts, ["c", "d"])
        with self.assertRaises(ConnectionError):
            async with policy.stream("a"):
                with self.assertRaises(ValueError):
                    mark()
                raise ConnectionError
        self.assertTrue(policy.gate.idle)

    async def test_no_refill_burst_when_decode_closes(self):
        policy = StreamAdmission(limit=4, initial=1, maximum=2, step=1)
        gate = policy.gate
        async with AsyncExitStack() as stack:
            async with policy.stream("decode") as (_, first):
                first()
                for key in ("x", "y"):
                    await stack.enter_async_context(policy.stream(key))
                queued = asyncio.create_task(gate.enter("z", None))
                await asyncio.sleep(0)
            self.assertEqual(gate.pending, ("z",))
            self.assertEqual(gate.slots, 1)
        await asyncio.wait_for(queued, 1)
        gate.leave("z")
        self.assertTrue(gate.idle)
