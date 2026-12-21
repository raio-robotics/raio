import asyncio

import raio
from raio import MS, Node, task


async def plan_path() -> str:
    """Takes about 600ms on the wall clock."""
    await asyncio.sleep(0.6)
    return "path"


class Controller(Node):
    @task
    async def plan(self):
        # The path is for 100ms, and the node waits for it no longer than 10ms on the wall clock.
        path = await raio.spawn(plan_path(), return_after=100 * MS, maxwait=10 * MS)
        print(f"{path} at {raio.now()}")

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(100 * MS)}")


raio.run(Controller())
