import json
import os
import signal
import subprocess
import sys
import time

import pytest

APP = """
import raio
from raio import InputPort, Node, OutputPort, reaction, task


class Camera(Node):
    frame = OutputPort[int]()

    @task
    async def capture(self):
        print("started", flush=True)
        for frame in range(1_000_000):
            await raio.wait(100 * raio.MS)
            self.frame.set(frame)


class Detector(Node):
    frame = InputPort[int]()

    @reaction(frame)
    def detect(self):
        pass


camera, detector = Camera(), Detector()
raio.connect(camera.frame, detector.frame, delay=5 * raio.MS)
raio.run(camera, detector)
"""


@pytest.fixture
def app(tmp_path, monkeypatch):
    """The path of a camera-and-detector app, with a registry of this test's own."""
    monkeypatch.setenv("RAIO_RUNTIME_DIR", str(tmp_path / "runtime"))
    path = tmp_path / "pipeline.py"
    path.write_text(APP)
    return path


def raio(*args):
    """Run the raio command and return what it printed."""
    command = [sys.executable, "-m", "raio", *map(str, args)]
    return subprocess.run(command, capture_output=True, text=True, check=True, timeout=15).stdout


def test_graph_describes_a_python_app_without_running_it(app):
    printed = raio("graph", app)
    assert "Camera (node 1)\n  output   frame\n  task     capture\n" in printed
    assert "  reaction detect <- frame\n" in printed
    assert "  Camera.frame -> Detector.frame after 5ms\n" in printed
    assert "started" not in printed
    assert raio("ps").splitlines() == ["PID  NODES  UPTIME  COMMAND"]


@pytest.fixture
def running_app(app):
    running = subprocess.Popen(
        [sys.executable, str(app)], stdout=subprocess.DEVNULL, start_new_session=True
    )
    try:
        yield running
    finally:
        if running.poll() is None:
            running.send_signal(signal.SIGINT)
            try:
                running.wait(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(running.pid, signal.SIGKILL)
                running.wait(timeout=5)


def test_a_running_python_app_is_listed_until_stop_ends_it(running_app):
    deadline = time.monotonic() + 10
    while not (apps := json.loads(raio("ps", "--json"))):
        assert time.monotonic() < deadline, "the app never registered"
        time.sleep(0.02)
    assert apps[0]["pid"] == running_app.pid
    assert [node["id"] for node in apps[0]["nodes"]] == [1, 2]
    assert "Detector (node 2)" in raio("graph", running_app.pid)
    raio("stop", running_app.pid)
    # The launcher ends as it does on ^C, once its nodes have ended, and leaves the registry.
    assert running_app.wait(timeout=10) == -signal.SIGINT
    assert json.loads(raio("ps", "--json")) == []
