import asyncio

import raio
from raio import MS, Node, task


async def compute(value):
    # Stands for a library built on asyncio, which a task cannot await on the node's thread.
    await asyncio.sleep(0.2)
    return value * 2


class Worker(Node):
    @task
    async def work(self):
        # A worker thread runs the coroutine, and its result arrives at a physical timestamp.
        result = await raio.spawn(compute(21))
        print(f"got {result} (physical: {raio.is_physical()})")

    @task
    async def tick(self):
        for _ in range(3):
            print(f"tick at {await raio.wait(10 * MS)}")


raio.run(Worker())
