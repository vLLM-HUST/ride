import asyncio
import unittest
from ride.sdk.admission import Admission

class Tests(unittest.IsolatedAsyncioTestCase):

    async def test_change_and_restore(self):
        a = Admission()
        self.assertEqual(await a.enter('active', 128), 'fifo@0')
        jobs = [asyncio.create_task(a.enter(k, n)) for (k, n) in [('long', 512), ('short', 128)]]
        await asyncio.sleep(0)
        with self.assertRaises(ValueError):
            a.change('unknown', 0)
        a.change('short', 0)
        with self.assertRaises(ValueError):
            a.change('fifo', 0)
        self.assertFalse(jobs[1].done())
        a.leave('active')
        self.assertEqual(await jobs[1], 'short@1')
        a.change('fifo', 1)
        a.leave('short')
        self.assertEqual(await jobs[0], 'fifo@2')
        a.leave('long')
        self.assertTrue(a.idle)

    async def test_cancel_and_owner(self):
        a = Admission()
        await a.enter('active', 1)
        with self.assertRaises(ValueError):
            await a.enter('active', 1)
        task = asyncio.create_task(a.enter('queued', 128))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        with self.assertRaises(ValueError):
            a.leave('wrong')
        a.leave('active')
        self.assertTrue(a.idle)

    async def test_age(self):
        a = Admission('short', max_age=0)
        await a.enter('active', 1)
        t = asyncio.create_task(a.enter('old', 512))
        u = asyncio.create_task(a.enter('new', 128))
        await asyncio.sleep(0)
        a.leave('active')
        await asyncio.sleep(0)
        self.assertTrue(t.done())
        a.leave('old')
        await u
        a.leave('new')

    async def test_capacity(self):
        a = Admission('short')
        await a.enter('held', 128)
        job = asyncio.create_task(a.enter('next', 128))
        await asyncio.sleep(0)
        self.assertFalse(job.done())
        a.resize(2, expected=0)
        self.assertEqual(await job, 'short@1')
        with self.assertRaises(ValueError):
            a.resize(0, 1)
        a.resize(1, 1)
        a.leave('held')
        self.assertFalse(a.idle)
        a.leave('next')
        self.assertTrue(a.idle)

    async def test_ready(self):
        from ride.sdk.admission import ReadyCapacity
        a = Admission()
        c = ReadyCapacity(a, 2)
        c.observe(['a', 'b'], 1)
        self.assertEqual(a.slots, 1)
        c.observe(['a', 'c'], 2)
        self.assertEqual(a.slots, 1)
        c.observe(['a', 'c'], 3)
        self.assertEqual(a.slots, 2)
        c.observe(['a'], 2)
        self.assertEqual(a.slots, 2)
        c.observe(['a'], 4)
        self.assertEqual(a.slots, 1)

    async def test_stream_exception(self):
        a = Admission()
        with self.assertRaises(RuntimeError):
            async with a.lease('r', 1):
                raise RuntimeError()
        self.assertTrue(a.idle)

    async def test_guard(self):
        from ride.sdk.protection import ProtectedAdmission
        for (cost, expected) in ((0.5, 'long'), (1.0, 'short')):
            a = ProtectedAdmission({384: cost}, 0.8)
            self.assertEqual(await a.enter('first', 128), 'guard@0')
            tasks = {i: asyncio.create_task(a.enter(i, n)) for (i, n) in [('long', 384), ('short', 128)]}
            await asyncio.sleep(0)
            a.leave('first')
            self.assertEqual(a.active, (expected,))
            self.assertEqual(await tasks[expected], 'guard@0')
            a.change('fifo', 0)
            a.leave(expected)
            other = next((k for k in tasks if k != expected))
            self.assertEqual(await tasks[other], 'fifo@1')
            a.leave(other)
            self.assertTrue(a.idle)


class Fifo(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_size_fifo_only(self):
        self.assertEqual(await Admission().enter('a',None),'fifo@0')
        with self.assertRaises(ValueError):
            await Admission('short').enter('a',None)
