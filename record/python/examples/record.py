"""Record a node, then replay it: run the example with the argument `record`, then with `replay`."""

import sys
import threading
import time

import raio
from raio import Action, InputPort, Node, OutputPort, task
from raio_record import Recorder, Replayer


class Sensor(Node):
    samples = Action[int]()
    out = OutputPort[int]()

    @task
    async def forward(self):
        threading.Thread(target=self.sample, daemon=True).start()
        # Each sample gets the wall clock at its arrival as its timestamp.
        async for sample in self.samples:
            self.out.set(sample)

    def sample(self):
        for sample in (1, 2, 3):
            time.sleep(0.01)
            self.samples.send(sample)
        self.samples.close()


class Monitor(Node):
    inp = InputPort[int]()

    @task
    async def show(self):
        async for sample in self.inp:
            print(f"sample {sample} at {raio.now()}")
        print(f"the sensor stopped at {raio.now()}")


sensor, monitor = Sensor(), Monitor()
raio.connect(sensor.out, monitor.inp)
if sys.argv[1] == "record":
    monitor.plugin(Recorder("monitor.recording"))
else:
    monitor.plugin(Replayer("monitor.recording"))
raio.run(sensor, monitor)
