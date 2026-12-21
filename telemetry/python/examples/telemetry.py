"""Show the lag of two nodes in the Rerun viewer: start the viewer with `rerun`, then run the
example. It takes the address of a viewer on another machine as its argument."""

import sys
import time

import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task
from raio_telemetry import Telemetry


class Camera(Node):
    """Sends a frame every 10 milliseconds, for 2.2 seconds."""

    out = OutputPort[int]()

    @task
    async def capture(self):
        for frame in range(1, 221):
            await raio.wait(10 * MS)
            self.out.set(frame)


class Detector(Node):
    """Handles each frame when it arrives. Every fiftieth frame takes 35 milliseconds of work."""

    frame = InputPort[int]()

    @reaction(frame)
    def detect(self):
        frame = self.frame.value
        if frame % 50 == 0:
            # The frames that arrive during the work wait, so the detector is behind.
            time.sleep(0.035)
            print(f"frame {frame} at {raio.now()} took long")


def telemetry():
    return Telemetry(viewer=sys.argv[1]) if len(sys.argv) > 1 else Telemetry()


camera, detector = Camera(), Detector()
raio.connect(camera.out, detector.frame)
camera.plugin(telemetry())
detector.plugin(telemetry())
raio.run(camera, detector)
