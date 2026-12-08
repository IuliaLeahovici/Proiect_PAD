import asyncio
import threading
import unittest
import pytest
from app.scheduler import PriorityScheduler

pytestmark = pytest.mark.unit

class Scheduling(unittest.IsolatedAsyncioTestCase):
    async def test_high_priority_and_no_starvation(self):
        scheduler = PriorityScheduler(workers=1, high_burst=2)
        await scheduler.start()
        gate, started = threading.Event(), threading.Event()
        order = []
        def blocking():
            started.set()
            gate.wait(5)
        blocker = asyncio.create_task(scheduler.submit('normal', blocking))
        for _ in range(100):
            if started.is_set(): break
            await asyncio.sleep(.01)
        normal = asyncio.create_task(scheduler.submit('normal', lambda: order.append('normal')))
        highs = [asyncio.create_task(scheduler.submit('high', lambda: order.append('high'))) for _ in range(4)]
        await asyncio.sleep(.02)
        gate.set()
        await asyncio.gather(blocker, normal, *highs)
        await scheduler.close()
        self.assertEqual(order[:3], ['high', 'high', 'normal'])
        self.assertEqual(len(order), 5)

if __name__ == '__main__': unittest.main()
