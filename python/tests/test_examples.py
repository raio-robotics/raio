import concurrent.futures
import re
import subprocess
import sys
from pathlib import Path

import pytest
import raio

EXAMPLES = Path(__file__).parent.parent / "examples"
NAMES = ["action", "hello", "join", "late_shutdown", "maxwait", "maxwait_node", "mixed", "physical"]
NAMES += ["ping_pong", "plugin", "reaction", "same_timestamp", "select_first", "serializer", "shutdown", "spawn", "sync"]
NAMES += ["spawn_maxwait", "spawn_physical"]


def run_example(name):
    """Run an example script to its end."""
    command = [sys.executable, str(EXAMPLES / f"{name}.py")]
    keys = "raio" if name == "action" else ""  # The action example reads its keys from stdin.
    return subprocess.run(command, input=keys, capture_output=True, text=True, timeout=60)


@pytest.fixture(scope="module")
def finished(rust_nodes):
    """Run every example at once, since each paces itself on the wall clock."""
    with concurrent.futures.ThreadPoolExecutor(len(NAMES)) as pool:
        return dict(zip(NAMES, pool.map(run_example, NAMES)))


def printed(finished, name):
    """Return the lines that an example printed."""
    result = finished[name]
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def test_action(finished):
    assert printed(finished, "action") == [f"echo {key}" for key in "raio"]


def test_hello(finished):
    assert printed(finished, "hello") == ["sink received 'hello world'"]


def test_join(finished):
    assert sorted(printed(finished, "join")) == sorted(
        [f"consume {i} at {i + 1}s" for i in range(4)]
        + [f"produce {i} at {700 * (i + 1)}ms" for i in range(4)]
    )


def test_late_shutdown(finished):
    assert sorted(printed(finished, "late_shutdown")) == [
        "clock shut down at (50ms, 1)",
        "planner shut down at (50ms, 1)",
        "tick at 50ms",
    ]
    # The clock, node 2, was at 50ms when the planner asked for a shutdown at 21ms.
    assert finished["late_shutdown"].stderr == (
        "warning: the app shuts down at (50ms, 1) and not at 21ms as requested: "
        "node 2 was at or past 21ms when it was asked\n"
    )


def test_maxwait(finished):
    # The controller went on without the planner, whose two plans are late.
    assert printed(finished, "maxwait") == [
        "control at 1ms",
        "control at 2ms",
        "control at 3ms",
        "received plan 1 of 1ms at (3ms, 1), late",
        "received plan 2 of 2ms at (3ms, 2), late",
    ]


def test_maxwait_node(finished):
    # The controller waited for the fast planner and went on without the slow one.
    assert printed(finished, "maxwait_node") == [
        "control at 1ms",
        "received fast plan of 1ms, on time",
        "control at 2ms",
        "control at 3ms",
        "received slow plan of 1ms, late",
    ]


def test_mixed(finished):
    assert printed(finished, "mixed") == [
        "{'name': 'celsius', 'value': 205.0} at 1ms",
        "{'name': 'celsius', 'value': 210.0} at 2ms",
    ]


def test_physical(finished):
    # The loop has no delay: Ping's clock gives every reply its timestamp.
    assert printed(finished, "physical") == [f"ping got {i}" for i in (1, 2, 3)]


def test_ping_pong(finished):
    # Each trip around the loop takes the delay of the connection back.
    assert printed(finished, "ping_pong") == [f"ping got {i} at {i}1ms" for i in (1, 2, 3)]


def test_plugin(finished):
    assert printed(finished, "plugin") == [
        "sink received 'hello'",
        "sink received 'hello world'",
        "inp got 46 bytes",
    ]


def test_reaction(finished):
    assert printed(finished, "reaction") == [
        "900ms: left 0 at 900ms, right none",
        "1s: left 0 at 900ms, right 0 at 1s",
        "1800ms: left 1 at 1800ms, right 0 at 1s",
        "2s: left 1 at 1800ms, right 1 at 2s",
        "2700ms: left 2 at 2700ms, right 1 at 2s",
        "3600ms: left 3 at 3600ms, right 1 at 2s",
        "4500ms: left 4 at 4500ms, right 1 at 2s",
        "5400ms: left 5 at 5400ms, right 1 at 2s",
    ]


def test_same_timestamp(finished):
    assert printed(finished, "same_timestamp") == ["worker sets 7 at 700ms", "sink got 7 at 700ms"]


def test_select_first(finished):
    assert printed(finished, "select_first") == [
        "900ms: left 0 at 900ms, right none",
        "1s: left 0 at 900ms, right 0 at 1s",
        "1800ms: left 1 at 1800ms, right 0 at 1s",
        "2s: left 1 at 1800ms, right 1 at 2s",
    ]


def test_serializer(finished):
    assert printed(finished, "serializer") == ["sink received 42"]


def test_shutdown(finished):
    assert sorted(printed(finished, "shutdown")) == [
        "sink got 0 at 1ms",
        "sink got 1 at 2ms",
        "sink got 2 at 3ms",
        "sink got 3 at 4ms",
        "sink shut down at (4ms, 1)",
        "ticker shut down at (4ms, 1)",
    ]


def test_spawn(finished):
    # The first path is for the timestamp of its call, 10ms, and the second for 50ms after it.
    assert printed(finished, "spawn") == [
        "path to goal 1 at 10ms",
        "control at 40ms",
        "path to goal 2 at 60ms",
        "control at 80ms",
    ]


def test_spawn_maxwait(finished):
    # The controller went on without the path, which is late.
    assert printed(finished, "spawn_maxwait") == [
        "control at 100ms",
        "control at 200ms",
        "control at 300ms",
        "path at (300ms, 1)",
    ]


def test_spawn_physical(finished):
    *control_lines, map_line = printed(finished, "spawn_physical")
    assert control_lines == ["control at 100ms", "control at 200ms"]
    # The map has the wall clock at its arrival as its timestamp, after the 250ms of the fetching.
    # A timestamp prints in the largest unit that divides it, which is nanoseconds in most runs.
    map_line_match = re.fullmatch(r"map at (\d+)(ns|us|ms)", map_line)
    assert map_line_match, map_line
    unit_count, unit = map_line_match.groups()
    assert int(unit_count) * getattr(raio, unit.upper()) >= 250 * raio.MS, map_line


def test_sync(finished):
    assert printed(finished, "sync") == [
        "1s: left 0 and right 0 at 1s",
        "2s: left 1 and right 1 at 2s",
        "3s: left 2 and right 2 at 3s",
    ]
