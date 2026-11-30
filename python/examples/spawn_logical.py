import asyncio

import raio
from raio import MS, Node, task


async def compute(value):
    await asyncio.sleep(0.005)
    return value * 2


class Worker(Node):
    @task
    async def work(self):
        result = await raio.spawn(compute(21), logical=25 * MS)
        print(f"got {result} at {raio.now()} (physical: {raio.is_physical()})")

    @task
    async def tick(self):
        for _ in range(3):
            print(f"tick at {await raio.wait(10 * MS)}")


raio.run(Worker())
