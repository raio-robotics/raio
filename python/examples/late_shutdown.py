import time

import raio
from raio import MS, S, Node, task


class Planner(Node):
    @task
    async def plan(self):
        await raio.wait(1 * MS)
        # The planner works at 1ms for 300 ms, and is that far behind its wall clock.
        time.sleep(0.3)
        # It asks for a shutdown at 21ms, which the clock has passed by then.
        raio.request_shutdown_after(20 * MS)

    def shutdown(self):
        print(f"planner shut down at {raio.now()}")


class Clock(Node):
    @task
    async def tick(self):
        await raio.wait(50 * MS)
        while True:
            print(f"tick at {raio.now()}")
            await raio.wait(1 * S)

    def shutdown(self):
        print(f"clock shut down at {raio.now()}")


# The app shuts down one microstep after the timestamp of the clock, with a warning.
raio.run(Planner(), Clock())
