import asyncio

import raio
from raio import MS, Node, task


async def plan_path(goal: int) -> str:
    """Takes about 20ms on the wall clock, as a call of an asyncio library may."""
    await asyncio.sleep(0.02)
    return f"path to goal {goal}"


class Controller(Node):
    @task
    async def plan(self):
        await raio.wait(10 * MS)
        # The path is for the timestamp of the call, and the node waits there for it.
        path = await raio.spawn(plan_path(1))
        print(f"{path} at {raio.now()}")
        # The path is for 50ms after the call, however long the planning takes.
        path = await raio.spawn(plan_path(2), return_after=50 * MS)
        print(f"{path} at {raio.now()}")

    @task
    async def control(self):
        # The node handles 40ms without the second path, which is for 60ms.
        for _ in range(2):
            print(f"control at {await raio.wait(40 * MS)}")


raio.run(Controller())
