"""Exercise the real RIDE in-process queue without starting the runtime."""
import asyncio
import unittest

from examples.r12_controller import c24, fill_c24


class TestRamp(unittest.IsolatedAsyncioTestCase):
    async def test_ramp_and_drain(self):
        await self._ramp(c24(), 8, 4)

    async def test_fill_and_drain(self):
        await self._ramp(fill_c24(), 12, 1)

    async def _ramp(self, control, maximum, step):
        first = []
        wake = [asyncio.Event() for _ in range(48)]
        order = []

        async def work(i):
            async with control.stream(str(i)) as (_, mark):
                first.append(mark)
                order.append(i)
                await wake[i].wait()

        tasks = [asyncio.create_task(work(i)) for i in range(48)]
        await asyncio.sleep(0)
        self.assertEqual(order, list(range(4)))
        saturated = 24 - maximum
        for i in range(saturated):
            first[i]()
            await asyncio.sleep(0)
            self.assertEqual(len(order), min(24, i + 1 + min(maximum, 4 + (i + 1) // step)))
        self.assertEqual(control.peak_prefill, maximum)
        self.assertEqual(control.peak_streams, 24)
        for event in wake[:saturated]:
            event.set()
        await asyncio.gather(*tasks[:saturated])
        self.assertEqual(control.gate.slots, 4)
        self.assertEqual(len(control.gate.active), maximum)
        self.assertEqual(len(order), 24)
        for event in wake[saturated:]:
            event.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 4)
        self.assertEqual(order, list(range(48)))
        self.assertTrue(control.gate.idle)

    async def test_cancel_before_and_after_first(self):
        control = c24()
        markers = []
        wait = asyncio.Event()

        async def wait_forever(i):
            async with control.stream(str(i)) as (_, mark):
                markers.append(mark)
                await wait.wait()

        tasks = [asyncio.create_task(wait_forever(i)) for i in range(7)]
        await asyncio.sleep(0)
        markers[0]()
        await asyncio.sleep(0)
        self.assertEqual(len(markers), 5)
        for task in reversed(tasks):
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(control.gate.idle)
        self.assertEqual(control.gate.slots, 4)

    async def test_stale_callback_cannot_change_reused_lease(self):
        control = c24()
        async with control.stream("x") as (_, stale):
            stale()
            with self.assertRaises(ValueError):
                stale()
        with self.assertRaises(OSError):
            async with control.stream("x") as (_, current):
                with self.assertRaises(ValueError):
                    stale()
                current()
                raise OSError("upstream failed")
        self.assertTrue(control.gate.idle)
        self.assertEqual(control.gate.slots, 4)


if __name__ == "__main__":
    unittest.main()