import os
import subprocess
import sys
from pathlib import Path

from conftest import lag_timestamps, lines_after
from raio import MS

EXAMPLE = Path(__file__).parent.parent / "examples" / "telemetry.py"


def test_telemetry(viewer):
    command = [sys.executable, str(EXAMPLE)]
    environment = {**os.environ, "EXAMPLE_VIEWER": viewer.address}
    example = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=60)
    assert example.returncode == 0, example.stderr
    assert example.stderr == ""
    assert example.stdout.splitlines() == [
        "frame 50 at 500ms took long",
        "frame 100 at 1s took long",
        "frame 150 at 1500ms took long",
        "frame 200 at 2s took long",
    ]

    received = viewer.received()
    frame_timestamps = [str(frame * 10 * MS) for frame in range(1, 221)]
    assert lag_timestamps(received, r"Camera\ 1") == frame_timestamps
    # The detector also moves to the timestamp at which the camera closes its output.
    detector_timestamps = lag_timestamps(received, r"Detector\ 2")
    assert detector_timestamps[:220] == frame_timestamps and len(detector_timestamps) == 221
    # The frame after a long one arrives 10 milliseconds into the 35 of the work.
    (late_frame,) = lines_after(received, r"/lag/Detector\ 2 at timestamp 510ms: ")
    assert float(late_frame) >= 25
