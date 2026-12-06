"""Bounded per-instance execution queues with starvation prevention."""
import asyncio
import contextvars
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from fastapi import HTTPException

class PriorityScheduler:
    def __init__(self, workers=4, capacity=200, high_burst=3):
        self.workers, self.capacity, self.high_burst = workers, capacity, high_burst
        self.queues = {"high": deque(), "normal": deque()}
        self.condition = asyncio.Condition()
        self.burst = 0
        self.completed = {"high": 0, "normal": 0}
        self.tasks = []
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="pad-db")
        self.closing = False

    async def start(self):
        self.tasks = [asyncio.create_task(self._worker()) for _ in range(self.workers)]

    async def close(self):
        async with self.condition:
            self.closing = True
            self.condition.notify_all()
        await asyncio.gather(*self.tasks)
        self.pool.shutdown(wait=True)

    async def submit(self, priority, operation):
        future = asyncio.get_running_loop().create_future()
        context = contextvars.copy_context()
        async with self.condition:
            if self.closing or sum(map(len, self.queues.values())) >= self.capacity:
                raise HTTPException(503, "Coada de cereri este plina", headers={"Retry-After": "1"})
            self.queues[priority].append((future, context, operation))
            self.condition.notify()
        return await future

    async def _worker(self):
        loop = asyncio.get_running_loop()
        while True:
            async with self.condition:
                await self.condition.wait_for(lambda: self.closing or any(self.queues.values()))
                if not any(self.queues.values()) and self.closing:
                    return
                priority = "high" if self.queues["high"] and (not self.queues["normal"] or self.burst < self.high_burst) else "normal"
                self.burst = self.burst + 1 if priority == "high" else 0
                future, context, operation = self.queues[priority].popleft()
            if future.cancelled():
                continue
            try:
                result = await loop.run_in_executor(self.pool, context.run, operation)
            except Exception as error:
                if not future.done():
                    future.set_exception(error)
            else:
                self.completed[priority] += 1
                if not future.done():
                    future.set_result(result)

    def stats(self):
        return {"scope": "per-api-instance", "workers": self.workers,
                "queued": {k: len(v) for k, v in self.queues.items()},
                "completed": self.completed.copy(), "max_high_burst": self.high_burst}
