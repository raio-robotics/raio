"""Record a node that spawns work, then replay it: run with `record`, then with `replay`."""

import asyncio
import os
import sys

import raio
from raio import Node, task
from raio_record import Recorder, Replayer


async def ask_server() -> int:
    """Stands for a request to a server, whose reply differs in every run."""
    print("asking the server")
    await asyncio.sleep(0.02)
    return os.getpid() % 100


class Controller(Node):
    @task
    async def plan(self):
        # A replay asks no server: the goal and its timestamp come from the recording.
        goal = await raio.spawn(ask_server(), physical=True)
        print(f"goal {goal} at {raio.now()}")


controller = Controller()
if sys.argv[1] == "record":
    controller.plugin(Recorder("controller.recording"))
else:
    controller.plugin(Replayer("controller.recording"))
raio.run(controller)
