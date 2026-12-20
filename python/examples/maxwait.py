import time

import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task


class Planner(Node):
    out = OutputPort[str]()

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        # The planner is busy for much longer than the maxwait of its connection.
        time.sleep(0.4)
        self.out.set("plan")


class Controller(Node):
    inp = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(1 * MS)}")

    @reaction(inp)
    def show(self):
        # The plan is late: its timestamp is earlier than the current one.
        print(f"received {self.inp.value} of {self.inp.time} at {raio.now()}")


planner, controller = Planner(), Controller()
# The controller waits for the planner no longer than 10ms on the wall clock.
raio.connect(planner.out, controller.inp, maxwait=10 * MS)
raio.run(planner, controller)
