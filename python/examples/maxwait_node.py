import time

import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task


class Planner(Node):
    out = OutputPort[str]()

    def __init__(self, busy_seconds: float):
        self.busy_seconds = busy_seconds

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        time.sleep(self.busy_seconds)
        self.out.set("plan")


class Controller(Node):
    fast = InputPort[str]()
    slow = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(1 * MS)}")

    @reaction(fast)
    def show_fast(self):
        self.show("fast", self.fast)

    @reaction(slow)
    def show_slow(self):
        self.show("slow", self.slow)

    def show(self, name: str, port: InputPort[str]):
        # A value is late when its timestamp is earlier than the current one.
        lateness = "late" if port.timestamp < raio.now() else "on time"
        print(f"received {name} {port.value} of {port.timestamp}, {lateness}")


# The slow planner is busy for much longer than the maxwait of the controller.
fast, slow, controller = Planner(0), Planner(0.4), Controller()
# The controller waits for each of its planners no longer than 100ms on the wall clock.
controller.maxwait(100 * MS)
raio.connect(fast.out, controller.fast)
raio.connect(slow.out, controller.slow)
raio.run(fast, slow, controller)
