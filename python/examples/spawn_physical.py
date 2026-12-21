import asyncio

import raio
from raio import MS, Node, task


async def fetch_map() -> str:
    """Takes about 250ms on the wall clock."""
    await asyncio.sleep(0.25)
    return "map"


class Controller(Node):
    @task
    async def fetch(self):
        # The map gets the wall clock at its arrival as its timestamp: the node never waits for it.
        fetched_map = await raio.spawn(fetch_map(), physical=True)
        print(f"{fetched_map} at {raio.now()}")

    @task
    async def control(self):
        for _ in range(2):
            print(f"control at {await raio.wait(100 * MS)}")


raio.run(Controller())
