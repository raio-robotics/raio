import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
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
def app_path(tmp_path, monkeypatch):
    """The path of a camera-and-detector app, with a runtime directory of this test's own."""
    # A socket's path has at most 104 bytes on macOS, where tmp_path alone can be longer.
    runtime_dir = tempfile.mkdtemp(prefix="raio-", dir="/tmp")
    monkeypatch.setenv("RAIO_RUNTIME_DIR", runtime_dir)
    app_path = tmp_path / "pipeline.py"
    app_path.write_text(APP)
    yield app_path
    shutil.rmtree(runtime_dir)


def raio(*args):
    """Run the raio command and return what it printed."""
    command = [sys.executable, "-m", "raio", *map(str, args)]
    return subprocess.run(command, capture_output=True, text=True, check=True, timeout=15).stdout


@pytest.fixture
def running_app(app_path):
    app_process = subprocess.Popen(
        [sys.executable, str(app_path)], stdout=subprocess.DEVNULL, start_new_session=True
    )
    try:
        yield app_process
    finally:
        if app_process.poll() is None:
            app_process.send_signal(signal.SIGINT)
            try:
                app_process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(app_process.pid, signal.SIGKILL)
                app_process.wait(timeout=5)


def test_a_running_python_app_answers_until_shutdown_ends_it(running_app):
    deadline = time.monotonic() + 10
    while not (listed_apps := json.loads(raio("ps", "--json"))):
        assert time.monotonic() < deadline, "the app never answered"
        time.sleep(0.02)
    app_status = listed_apps[0]
    assert app_status["pid"] == running_app.pid
    assert [(node["id"], node["name"], node["state"]) for node in app_status["nodes"]] == [
        (1, "Camera", "running"),
        (2, "Detector", "running"),
    ]
    graph_text = raio("graph", app_status["id"])
    assert "Camera (node 1)\n  output   frame\n  task     capture\n" in graph_text
    assert "  reaction detect <- frame\n" in graph_text
    assert "  Camera.frame -> Detector.frame after 5ms\n" in graph_text
    assert raio("shutdown", app_status["id"]) == ""
    # raio.run returns once the nodes have ended, and the program ends as it would after it.
    assert running_app.wait(timeout=10) == 0
    assert json.loads(raio("ps", "--json")) == []
