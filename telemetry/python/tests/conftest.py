import subprocess
from pathlib import Path

import pytest

TELEMETRY = Path(__file__).parents[2]  # the folder of the workspace of `raio_telemetry`


class Viewer:
    """The program that stands in for the Rerun viewer: `telemetry/tests/support/test_viewer.rs`.

    It prints a line for each thing that it receives.
    """

    def __init__(self):
        program = TELEMETRY / "target" / "debug" / "examples" / "test_viewer"
        pipe = subprocess.PIPE
        self.program = subprocess.Popen([program], stdin=pipe, stdout=pipe, text=True)
        self.address = self.program.stdout.readline().rstrip("\n")

    def received(self) -> list[str]:
        """End the program, and return the lines that it printed for what it received."""
        printed, _ = self.program.communicate(timeout=60)
        assert self.program.returncode == 0
        return printed.splitlines()


@pytest.fixture(scope="session")
def viewer_program():
    """Build the program that stands in for the viewer."""
    # This selects the package that `cargo test` in that folder selects, so cargo uses what
    # that has built.
    command = ["cargo", "build", "--quiet", "--example", "test_viewer"]
    subprocess.run(command, cwd=TELEMETRY, check=True)


@pytest.fixture
def start_viewer(viewer_program):
    """Return what starts a viewer. The viewers that a test started end with the test."""
    viewers = []

    def start() -> Viewer:
        viewers.append(Viewer())
        return viewers[-1]

    yield start
    for viewer in viewers:
        viewer.program.kill()
        viewer.program.wait()


@pytest.fixture
def viewer(start_viewer):
    return start_viewer()


def lines_after(received: list[str], start: str) -> list[str]:
    """Return the lines among `received` that start with `start`, without it."""
    return [line.removeprefix(start) for line in received if line.startswith(start)]


def lag_timestamps(received: list[str], line_name: str) -> list[str]:
    """Return the timestamps of the values of a line, in the order in which the viewer got them.

    Each lag is a number of milliseconds that is not negative.
    """
    timestamps = []
    for value in lines_after(received, f"/lag/{line_name} at timestamp "):
        timestamp, lag = value.split(": ")
        assert float(lag) >= 0, value
        timestamps.append(timestamp)
    return timestamps
