from __future__ import annotations

import asyncio
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

import pytest
import raio
from raio import MS, US, Action, InputPort, Node, OutputPort, Time, reaction, task
from raio_record import Recorder, Replayer


async def double(reading: int) -> int:
    print(f"doubling {reading} runs", file=sys.stderr)
    return reading * 2


async def plan_once_released(release: threading.Event) -> str:
    print("slow planning runs", file=sys.stderr)
    release.wait()
    return "slow plan"


async def plan() -> str:
    print("planning runs", file=sys.stderr)
    await asyncio.sleep(0.001)
    return "plan"


async def fail() -> None:
    print("failing runs", file=sys.stderr)
    raise ValueError("no path")


class Subject(Node):
    """Gets every kind of event that a recording holds, and prints each with its timestamp."""

    replies = InputPort[int]()
    limits = InputPort[int]()
    physical_limits = InputPort[int]()
    delayed_limits = InputPort[int]()
    readings = Action[int]()
    counts = OutputPort[int]()
    forwarded = OutputPort[str]()

    def log(self, line: str):
        print(line)
        self.forwarded.set(line)

    @task
    async def count(self):
        """Gets late values: the node goes on without the reply to each count."""
        for count in range(2):
            await raio.wait(1 * MS)
            self.counts.set(count)
            reply = await self.replies
            self.log(f"reply {reply} sent for {self.replies.timestamp} at {raio.now()}")

    @task
    async def limit(self):
        """Gets values that are on time, and then the closing of the input."""
        async for limit in self.limits:
            self.log(f"limit {limit} at {raio.now()}")
        self.log(f"limits closed at {raio.now()}")

    @task
    async def limit_physically(self):
        """Gets the values of a physical connection, each at a timestamp of the wall clock."""
        async for limit in self.physical_limits:
            self.log(f"physical limit {limit} at {raio.now()}")
        self.log(f"physical limits closed at {raio.now()}")

    @task
    async def limit_later(self):
        """Gets the values of a delayed connection, whose input closes before its last value."""
        async for limit in self.delayed_limits:
            self.log(f"delayed limit {limit} at {raio.now()}")
        self.log(f"delayed limits closed at {raio.now()}")

    @task
    async def read(self):
        """Gets the values of an action, a physical result for each, and its closing."""
        self.handled = threading.Event()
        threading.Thread(target=self.send_readings, daemon=True).start()
        async for reading in self.readings:
            self.log(f"reading {reading} at {raio.now()}")
            result = await raio.spawn(double(reading), physical=True)
            self.log(f"double {result} at {raio.now()}")
            self.handled.set()
        self.log(f"readings closed at {raio.now()}")

    def send_readings(self):
        for reading in (1, 2):
            time.sleep(0.02)
            self.handled.clear()
            self.readings.send(reading)
            # The task waits for the next reading, or for the closing of the action, once it
            # has the result for this one.
            self.handled.wait()
        self.readings.close()

    @task
    async def plan(self):
        """Gets a late result, a result that is on time, and the error of a coroutine."""
        self.release = threading.Event()
        # The node goes on without the result once the wall clock has reached 3ms. The planning
        # ends after the first tick, at 40ms.
        slow_planning = plan_once_released(self.release)
        result = await raio.spawn(slow_planning, return_after=3 * MS, maxwait=Time.ZERO)
        self.log(f"{result} at {raio.now()}")
        self.log(f"{await raio.spawn(plan(), return_after=50 * MS)} at {raio.now()}")
        try:
            await raio.spawn(fail(), return_after=10 * MS)
        except ValueError as error:
            self.log(f"{type(error).__name__} {error} at {raio.now()}")

    @task
    async def tick(self):
        """Asks the app to shut down, at a timestamp after every other event."""
        for tick in range(1, 6):
            await raio.wait(40 * MS)
            self.log(f"tick {tick} at {raio.now()}")
            self.release.set()
        raio.request_shutdown()
        await raio.wait(1 * raio.HOUR)

    def shutdown(self):
        print(f"shut down at {raio.now()}")


class Echo(Node):
    """Replies to each count with the count plus 10, at the timestamp of the count."""

    inp = InputPort[int]()
    out = OutputPort[int]()

    @reaction(inp)
    def reply(self):
        self.out.set(self.inp.value + 10)


class LimitSource(Node):
    """Sends two limits and ends, which closes its output."""

    out = OutputPort[int]()

    @task
    async def send(self):
        for limit in (100, 200):
            await raio.wait(5 * MS)
            self.out.set(limit)


class Sink(Node):
    inp = InputPort[str]()

    @task
    async def show(self):
        async for line in self.inp:
            print(f"sink got {line!r} at {raio.now()}")


def run_app(capfd, plugin, **options):
    """Run the app with a plugin on the subject. Return what the nodes printed, and the errors."""
    subject, echo, limit_source, sink = Subject(), Echo(), LimitSource(), Sink()
    raio.connect(subject.counts, echo.inp)
    # The subject never waits for the echo, so each reply is late.
    raio.connect(echo.out, subject.replies, maxwait=Time.ZERO)
    raio.connect(limit_source.out, subject.limits)
    raio.connect(limit_source.out, subject.physical_limits, physical=True)
    raio.connect(limit_source.out, subject.delayed_limits, delay=3 * MS)
    raio.connect(subject.forwarded, sink.inp)
    subject.plugin(plugin)
    raio.run(subject, echo, limit_source, sink, **options)
    captured = capfd.readouterr()
    # The subject and the sink print from two processes.
    lines = captured.out.splitlines()
    subject_lines = [line for line in lines if not line.startswith("sink got")]
    sink_lines = [line for line in lines if line.startswith("sink got")]
    return (subject_lines, sink_lines), captured.err


def test_a_replayed_node_prints_and_sends_what_the_recorded_node_did(capfd, tmp_path):
    path = tmp_path / "subject.recording"
    recorded, errors = run_app(capfd, Recorder(path))
    subject_lines = recorded[0]

    def has_line(start):
        return any(line.startswith(start) for line in subject_lines)

    # A late value and a late result are handled at a microstep.
    assert has_line("reply 10 sent for 1ms at ("), subject_lines
    assert has_line("slow plan at ("), subject_lines
    assert has_line("reading 2 at "), subject_lines
    assert has_line("double 4 at "), subject_lines
    assert has_line("ValueError no path at "), subject_lines
    assert has_line("limits closed at "), subject_lines
    assert has_line("physical limit 200 at "), subject_lines
    assert has_line("physical limits closed at "), subject_lines
    assert has_line("delayed limit 200 at 13ms"), subject_lines
    assert has_line("delayed limits closed at "), subject_lines
    assert has_line("readings closed at "), subject_lines
    assert subject_lines[-1] == "shut down at (200ms, 1)"
    assert sorted(errors.splitlines()) == [
        "doubling 1 runs",
        "doubling 2 runs",
        "failing runs",
        "planning runs",
        "slow planning runs",
    ]

    # A replayed node runs none of its coroutines, and Python does not warn of them.
    assert run_app(capfd, Replayer(path)) == (recorded, "")
    assert run_app(capfd, Replayer(path), fast_forward=True) == (recorded, "")


class ThreeOutputs(Node):
    """Sends a number on each of its outputs and ends, which closes the three together."""

    first = OutputPort[int]()
    second = OutputPort[int]()
    third = OutputPort[int]()

    @task
    async def send(self):
        await raio.wait(1 * MS)
        for out in (self.first, self.second, self.third):
            out.set(1)
        await raio.wait(3 * MS)


class ThreeInputs(Node):
    """Prints what it sees of its inputs, each line with the timestamp at which it sees it."""

    first = InputPort[int]()
    second = InputPort[int]()
    third = InputPort[int]()

    @reaction(first, second, third)
    def show(self):
        print(f"a value at {raio.now()}")

    async def wait_for(self, name: str):
        async for _ in getattr(self, name):
            pass
        print(f"{name} closed at {raio.now()}")

    @task
    async def wait_for_every_input(self):
        """Waits for the three inputs at once."""
        await raio.gather(*(self.wait_for(name) for name in ("first", "second", "third")))
        print(f"every input closed at {raio.now()}")

    @task
    async def wait_for_second(self):
        await self.wait_for("second")

    @task
    async def read_closed(self):
        """Reads whether each input has closed, without waiting for an input."""
        while True:
            closed = [port.closed for port in (self.first, self.second, self.third)]
            print(f"read closed as {closed} at {raio.now()}")
            if all(closed):
                break
            await raio.wait(100 * US)


def run_three_inputs(capfd, plugin) -> list[str]:
    three_outputs, three_inputs = ThreeOutputs(), ThreeInputs()
    for name in ("first", "second", "third"):
        raio.connect(getattr(three_outputs, name), getattr(three_inputs, name))
    three_inputs.plugin(plugin)
    raio.run(three_outputs, three_inputs)
    return capfd.readouterr().out.splitlines()


def test_a_replayed_node_sees_each_of_its_inputs_close_at_the_timestamp_of_the_recorded_run(
    capfd, tmp_path
):
    path = tmp_path / "three_inputs.recording"
    recorded = run_three_inputs(capfd, Recorder(path))

    def timestamps(start):
        return [line.removeprefix(start) for line in recorded if line.startswith(start)]

    assert timestamps("a value at ") == ["1ms"]
    # Each input closes at a timestamp of its own. Both tasks that wait for the second input
    # resume there, and the task that waits for the three ends when the last of them closes.
    closing_timestamps = [timestamps(f"{name} closed at ") for name in ("first", "second", "third")]
    assert [len(timestamps) for timestamps in closing_timestamps] == [1, 2, 1], recorded
    assert closing_timestamps[1][0] == closing_timestamps[1][1]
    assert timestamps("every input closed at ")[0] in sum(closing_timestamps, [])
    closed_readings = timestamps("read closed as ")
    assert closed_readings[0] == "[False, False, False] at 0ns", recorded
    assert closed_readings[-1].startswith("[True, True, True] at "), recorded

    for _ in range(3):
        assert run_three_inputs(capfd, Replayer(path)) == recorded


async def sleep_without_end() -> int:
    await asyncio.sleep(3600)
    return 0


async def seven() -> int:
    return 7


class Feeder(Node):
    """Sends a count each 30ms without end, and asks the app to shut down at a count, if any."""

    out = OutputPort[int]()

    def __init__(self, shutdown_count: int | None = None):
        self.shutdown_count = shutdown_count

    @task
    async def feed(self):
        count = 0
        while True:
            await raio.wait(30 * MS)
            count += 1
            self.out.set(count)
            if count == self.shutdown_count:
                raio.request_shutdown()


class Stopper(Node):
    """Prints each count, each of five ticks and a result, and forwards what it prints.

    After the last tick it asks the app to shut down, unless the test is to interrupt the app.
    """

    counts = InputPort[int]()
    out = OutputPort[str]()

    def __init__(self, is_interrupted: bool = False):
        self.is_interrupted = is_interrupted

    def log(self, line: str):
        print(line)
        self.out.set(line)

    @task
    async def count(self):
        async for count in self.counts:
            self.log(f"count {count} at {raio.now()}")

    @task
    async def tick(self):
        for tick in range(1, 6):
            await raio.wait(40 * MS)
            self.log(f"tick {tick} at {raio.now()}")
        if not self.is_interrupted:
            raio.request_shutdown()

    @task
    async def compute(self):
        """Spawns a coroutine whose result the node never gets, then one whose result it gets."""
        unfinished = raio.spawn(sleep_without_end(), physical=True)
        self.log(f"result {await raio.spawn(seven(), return_after=1 * MS)} at {raio.now()}")
        self.log(f"result {await unfinished} at {raio.now()}")

    def shutdown(self):
        print(f"shut down at {raio.now()}")


class ShutdownSink(Node):
    """Prints each line that it receives, and the timestamp at which it shuts down."""

    inp = InputPort[str]()

    @task
    async def show(self):
        async for line in self.inp:
            print(f"sink got {line!r} at {raio.now()}")

    def shutdown(self):
        print(f"sink shut down at {raio.now()}")


def run_stopper(plugin, is_interrupted: bool = False, feeder_shutdown_count: int | None = None):
    """Run a stopper with a plugin between a feeder and a sink."""
    feeder, stopper, sink = Feeder(feeder_shutdown_count), Stopper(is_interrupted), ShutdownSink()
    raio.connect(feeder.out, stopper.counts)
    raio.connect(stopper.out, sink.inp)
    stopper.plugin(plugin)
    raio.run(feeder, stopper, sink)


def split_lines(printed: str) -> tuple[list[str], list[str]]:
    """Return the lines of the stopper and those of the sink, which print from two processes."""
    lines = printed.splitlines()
    sink_lines = [line for line in lines if line.startswith("sink ")]
    return [line for line in lines if line not in sink_lines], sink_lines


def test_an_app_with_a_replayed_node_shuts_down_at_the_timestamp_of_the_recorded_shutdown(
    capfd, tmp_path
):
    path = tmp_path / "stopper.recording"
    run_stopper(Recorder(path))
    recorded = split_lines(capfd.readouterr().out)
    stopper_lines, sink_lines = recorded
    # The coroutine that still runs at the shutdown gives no result.
    results = [line for line in stopper_lines if line.startswith("result ")]
    assert results == ["result 7 at 1ms"] and "tick 5 at 200ms" in stopper_lines
    # The sink receives up to the last line that the stopper sends, and both shut down at one
    # timestamp.
    assert stopper_lines[-1].startswith("shut down at "), stopper_lines
    assert sink_lines[-2].startswith(f"sink got {stopper_lines[-2]!r} at "), sink_lines
    assert sink_lines[-1] == f"sink {stopper_lines[-1]}"

    # The replayed stopper asks for the shutdown when it starts, so its outputs stay open until
    # the sink has every line, in each run.
    for _ in range(3):
        run_stopper(Replayer(path))
        assert split_lines(capfd.readouterr().out) == recorded
    # A request of another node for an earlier shutdown does not move the recorded one.
    run_stopper(Replayer(path), feeder_shutdown_count=1)
    assert split_lines(capfd.readouterr().out) == recorded


class NamedTicker(Node):
    """Prints a tick each 10ms without end, and asks the app to shut down at a tick, if any."""

    def __init__(self, name: str, shutdown_tick: int | None = None):
        self.name, self.shutdown_tick = name, shutdown_tick

    @task
    async def tick(self):
        tick = 0
        while True:
            tick += 1
            print(f"{self.name} tick {tick} at {await raio.wait(10 * MS)}")
            if tick == self.shutdown_tick:
                raio.request_shutdown()

    def shutdown(self):
        print(f"{self.name} shut down at {raio.now()}")


def test_two_replayed_nodes_shut_down_each_at_its_recorded_timestamp_and_the_others_at_the_later(
    capfd, tmp_path
):
    tickers = {"early": NamedTicker("early", 3), "late": NamedTicker("late", 6)}
    recorded = {}
    for name, ticker in tickers.items():
        ticker.plugin(Recorder(tmp_path / f"{name}.recording"))
        raio.run(ticker)
        recorded[name] = capfd.readouterr().out.splitlines()
    assert recorded["early"][-1] == "early shut down at (30ms, 1)"
    assert recorded["late"][-1] == "late shut down at (60ms, 1)"

    # The request of either replayed ticker can reach the coordinator first, so the app runs
    # several times. Each replayed ticker offers its recorded timestamp and takes no other.
    for _ in range(5):
        replayed = [NamedTicker("early", 3), NamedTicker("late", 6)]
        for ticker in replayed:
            ticker.plugin(Replayer(tmp_path / f"{ticker.name}.recording"))
        raio.run(*replayed, NamedTicker("live"))
        captured = capfd.readouterr()
        lines = captured.out.splitlines()
        for name in recorded:
            assert [line for line in lines if line.startswith(name)] == recorded[name]
        # The ticker that is not replayed runs on until the later of the two timestamps.
        live_lines = [line.replace("late", "live") for line in recorded["late"]]
        assert [line for line in lines if line.startswith("live")] == live_lines
        assert captured.err == ""


INTERRUPTED = """
import sys

from raio_record import Recorder, Replayer
from test_replay import run_stopper

plugin = {"record": Recorder, "replay": Replayer}[sys.argv[1]]
run_stopper(plugin(sys.argv[2]), is_interrupted=True)
"""


def start_app(script, *arguments):
    """Start an app of this file in a process group of its own, as it has in a terminal."""
    environment = {**os.environ, "PYTHONPATH": os.path.dirname(__file__)}
    command = [sys.executable, str(script), *map(str, arguments)]
    pipe = subprocess.PIPE
    options = {"stdout": pipe, "stderr": pipe, "text": True, "env": environment}
    return subprocess.Popen(command, start_new_session=True, **options)


def read_lines_until(app, lines: list[str], is_reached):
    """Add the lines that the app prints to `lines` until `is_reached()` holds."""
    while not is_reached():
        line = app.stdout.readline()
        assert line, f"the app ended after {lines}"
        lines.append(line)


def test_a_replayed_node_shuts_down_at_the_timestamp_of_a_recorded_interrupt(tmp_path):
    script, path = tmp_path / "interrupted.py", tmp_path / "stopper.recording"
    script.write_text(INTERRUPTED)
    app = start_app(script, "record", path)
    lines = []
    read_lines_until(app, lines, lambda: "tick 5 at 200ms\n" in lines)
    os.killpg(app.pid, signal.SIGINT)
    printed, _ = app.communicate(timeout=30)
    assert app.returncode == -signal.SIGINT
    recorded_lines, _ = split_lines("".join(lines) + printed)
    assert recorded_lines[-1].startswith("shut down at "), recorded_lines

    # No interrupt ends the replay: the app shuts down at the timestamp at which the interrupt
    # shut the recorded stopper down.
    printed, errors = start_app(script, "replay", path).communicate(timeout=30)
    assert errors == ""
    stopper_lines, sink_lines = split_lines(printed)
    assert stopper_lines == recorded_lines
    assert sink_lines[-1] == f"sink {recorded_lines[-1]}"


class SlowSender(Node):
    """Promises its receiver 50ms, then lets it wait until the file `release_path` exists."""

    out = OutputPort[int]()

    def __init__(self, release_path: str):
        self.release_path = release_path

    @task
    async def start(self):
        await raio.wait(25 * MS)
        await raio.wait(25 * MS)
        while not os.path.exists(self.release_path):
            time.sleep(0.001)


class Waiter(Node):
    """Prints each count and, with a timer, a tick each 25ms.

    It waits for the slow sender from 50ms on.
    """

    counts = InputPort[int]()
    slow = InputPort[int]()

    def __init__(self, has_timer: bool):
        self.has_timer = has_timer

    @reaction(counts)
    def count(self):
        print(f"count {self.counts.value} at {raio.now()}")

    @task
    async def tick(self):
        tick = 0
        while self.has_timer:
            await raio.wait(25 * MS)
            tick += 1
            print(f"tick {tick} at {raio.now()}")

    def shutdown(self):
        print(f"shut down at {raio.now()}")


class Arrival(raio.Plugin):
    """Prints a line when the count 5 arrives, which the node handles at 150ms."""

    def on_input(self, port, timestamp, value_timestamp, value):
        if timestamp == 150 * MS:
            print("count 5 arrived")


def run_waiter(*plugins, has_timer: bool, release_path: str):
    """Run a waiter with plugins between a feeder and a slow sender."""
    feeder, slow_sender, waiter = Feeder(), SlowSender(release_path), Waiter(has_timer)
    raio.connect(feeder.out, waiter.counts)
    raio.connect(slow_sender.out, waiter.slow)
    for plugin in plugins:
        waiter.plugin(plugin)
    raio.run(feeder, slow_sender, waiter)


WAITING = """
import sys

from raio_record import Recorder, Replayer
from test_replay import Arrival, run_waiter

mode, path, has_timer, release_path = sys.argv[1:]
plugins = {"record": [Recorder(path), Arrival()], "replay": [Replayer(path)]}[mode]
run_waiter(*plugins, has_timer=has_timer == "True", release_path=release_path)
"""


def record_and_replay_an_interrupted_waiter(tmp_path, has_timer: bool):
    """Return the lines of a waiter and those of its replay.

    The recorded waiter is interrupted while it waits for the slow sender, with the counts from 2
    on in its queue. The replayed waiter waits for no sender, and no interrupt ends its app.
    """
    script, path = tmp_path / "waiting.py", tmp_path / "waiter.recording"
    release_path = tmp_path / "release"
    script.write_text(WAITING)
    app = start_app(script, "record", path, has_timer, release_path)
    lines = []
    # The waiter has handled the count 1. The count 5 arrives when the wall clock is well past
    # the timestamps of the events that the waiter holds.
    steps = {"count 1 at 30ms\n", "count 5 arrived\n"}
    read_lines_until(app, lines, lambda: steps <= set(lines))
    os.killpg(app.pid, signal.SIGINT)
    # The slow sender sends nothing before the waiter has shut down.
    read_lines_until(app, lines, lambda: lines[-1].startswith("shut down at "))
    release_path.touch()
    printed, _ = app.communicate(timeout=30)
    assert app.returncode == -signal.SIGINT and printed == ""
    lines.remove("count 5 arrived\n")
    printed, errors = start_app(script, "replay", path, has_timer, release_path).communicate(
        timeout=30
    )
    assert errors == ""
    return "".join(lines).splitlines(), printed.splitlines()


def test_a_replayed_node_handles_no_value_that_the_interrupted_node_held_for_a_slow_sender(
    tmp_path,
):
    recorded_lines, lines = record_and_replay_an_interrupted_waiter(tmp_path, has_timer=False)
    # The interrupt shuts the waiter down at the timestamp of the count 2, which it holds until
    # the slow sender promises a later timestamp.
    assert recorded_lines == ["count 1 at 30ms", "shut down at 60ms"]
    assert lines == recorded_lines


def test_a_replayed_node_runs_no_timer_that_the_interrupted_node_held_for_a_slow_sender(tmp_path):
    recorded_lines, lines = record_and_replay_an_interrupted_waiter(tmp_path, has_timer=True)
    # The interrupt shuts the waiter down at the timestamp of its second tick, which comes
    # before the count 2.
    assert recorded_lines == ["tick 1 at 25ms", "count 1 at 30ms", "shut down at 50ms"]
    assert lines == recorded_lines


class Ticker(Node):
    """Sends two counts, a millisecond apart."""

    out = OutputPort[int]()

    @task
    async def tick(self):
        for count in range(2):
            await raio.wait(1 * MS)
            self.out.set(count)


class Printer(Node):
    inp = InputPort[int]()

    @task
    async def show(self):
        async for value in self.inp:
            print(f"got {value} at {raio.now()}")


class Decimal:
    """Sends a number as decimal text."""

    def serialize(self, value):
        return str(value).encode()

    def deserialize(self, data):
        return int(data.decode())


def run_printer(*plugins, **connection_options):
    """Run a printer with plugins after a ticker."""
    ticker, printer = Ticker(), Printer()
    raio.connect(ticker.out, printer.inp, **connection_options)
    for plugin in plugins:
        printer.plugin(plugin)
    raio.run(ticker, printer)


def test_a_recording_of_a_node_with_another_serializer_stops_the_node_at_its_start(capfd, tmp_path):
    path = tmp_path / "printer.recording"
    run_printer(Recorder(path))
    with pytest.raises(RuntimeError, match=r"node 2 \(Printer\) exited with status 1"):
        run_printer(Replayer(path), serializer=Decimal())
    captured = capfd.readouterr()
    assert captured.out.splitlines() == ["got 0 at 1ms", "got 1 at 2ms"]
    refusal = (
        f"RuntimeError: the recording {path} does not fit the node: port 0 is an input with the "
        "serializer pickle in the recording (`inp`), and an input with the serializer "
        "test_replay.Decimal in this node (`inp`)"
    )
    assert refusal in captured.err


def test_a_recording_of_a_node_with_other_ports_stops_the_node_at_its_start(capfd, tmp_path):
    path = tmp_path / "printer.recording"
    run_printer(Recorder(path))
    ticker = Ticker()
    ticker.plugin(Replayer(path))
    with pytest.raises(RuntimeError, match=r"node 1 \(Ticker\) exited with status 1"):
        raio.run(ticker)
    refusal = (
        f"RuntimeError: the recording {path} does not fit the node: port 0 is an input with the "
        "serializer pickle in the recording (`inp`), and an output in this node (`out`)"
    )
    assert refusal in capfd.readouterr().err


def test_a_file_that_is_no_recording_stops_the_node_at_its_start_with_a_message(capfd, tmp_path):
    path = tmp_path / "printer.recording"
    for content, refusal in [
        (None, f"RuntimeError: cannot open the recording {path}: "),
        (
            b"raio recording 2\nthe records",
            f"RuntimeError: {path} is not a recording that this version of raio_record reads: it "
            'starts with "raio recording 2\\n", not with "raio recording 1\\n"',
        ),
    ]:
        if content is not None:
            path.write_bytes(content)
        with pytest.raises(RuntimeError, match=r"node 2 \(Printer\) exited with status 1"):
            run_printer(Replayer(path))
        assert refusal in capfd.readouterr().err


def test_two_replayers_stop_their_node_at_its_start_with_a_message_that_names_both(capfd, tmp_path):
    path, second_path = tmp_path / "printer.recording", tmp_path / "second.recording"
    run_printer(Recorder(path))
    shutil.copy(path, second_path)
    with pytest.raises(RuntimeError, match=r"node 2 \(Printer\) exited with status 1"):
        run_printer(Replayer(path), Replayer(second_path))
    refusal = (
        f"Replayer('{path}') and Replayer('{second_path}') both supply the events of the node; "
        "a node takes one plugin that supplies events"
    )
    assert refusal in capfd.readouterr().err


def test_a_recorder_on_a_replayed_node_writes_the_recording_again(capfd, tmp_path):
    path, second_path = tmp_path / "printer.recording", tmp_path / "second.recording"
    run_printer(Recorder(path))
    run_printer(Recorder(second_path), Replayer(path))
    assert capfd.readouterr().out.splitlines() == ["got 0 at 1ms", "got 1 at 2ms"] * 2
    assert second_path.read_bytes() == path.read_bytes()
    assert path.read_bytes().startswith(b"raio recording 1\n")


ENDLESS = """
import sys

import raio
from raio import MS, InputPort, Node, OutputPort, task
from raio_record import Recorder, Replayer


class Ticker(Node):
    out = OutputPort[int]()

    @task
    async def tick(self):
        count = 0
        while True:
            await raio.wait(10 * MS)
            self.out.set(count)
            count += 1


class Printer(Node):
    inp = InputPort[int]()

    @task
    async def show(self):
        async for value in self.inp:
            print(f"got {value} at {raio.now()}")


ticker, printer = Ticker(), Printer()
raio.connect(ticker.out, printer.inp)
plugin = {"record": Recorder, "replay": Replayer}[sys.argv[1]]
printer.plugin(plugin(sys.argv[2]))
raio.run(ticker, printer)
"""


def test_the_recording_of_a_killed_node_replays_each_event_that_the_node_handled(tmp_path):
    script, path = tmp_path / "endless.py", tmp_path / "printer.recording"
    script.write_text(ENDLESS)

    def start(mode, line_count=5):
        """Start the app in a process group of its own, and return it and its first lines."""
        command = [sys.executable, str(script), mode, str(path)]
        pipe = subprocess.PIPE
        app = subprocess.Popen(command, stdout=pipe, stderr=pipe, text=True, start_new_session=True)
        return app, [app.stdout.readline() for _ in range(line_count)]

    app, recorded_lines = start("record")
    os.killpg(app.pid, signal.SIGKILL)
    app.communicate(timeout=30)
    assert recorded_lines == [f"got {count} at {10 * (count + 1)}ms\n" for count in range(5)]

    app, replayed_lines = start("replay")
    assert replayed_lines == recorded_lines
    # The recording holds no shutdown, so the node waits once it has handled every event.
    os.killpg(app.pid, signal.SIGINT)
    app.communicate(timeout=30)

    # A node that is killed while it writes an event leaves a part of the record, and has not
    # handled the event. The replay ends before that record: here the fifth count, which follows
    # the first line of the file, the ports and four counts.
    recording = path.read_bytes()
    record_end = len(b"raio recording 1\n")
    for _ in range(6):
        record_end += 4 + int.from_bytes(recording[record_end : record_end + 4], "little")
    path.write_bytes(recording[: record_end - 1])
    app, replayed_lines = start("replay", line_count=4)
    assert replayed_lines == recorded_lines[:4]
    os.killpg(app.pid, signal.SIGINT)
    assert app.communicate(timeout=30)[0] == ""
