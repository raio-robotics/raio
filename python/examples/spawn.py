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
        for goal in (1, 2):
            # The path is for 50ms after the call, however long the planning takes.
            path = await raio.spawn(plan_path(goal), return_after=50 * MS)
            print(f"{path} at {raio.now()}")

    @task
    async def control(self):
        # The planning runs on a worker thread, so this task runs at each of its timestamps.
        for _ in range(4):
            print(f"control at {await raio.wait(30 * MS)}")


raio.run(Controller())
