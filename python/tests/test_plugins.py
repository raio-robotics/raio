import os
import pickle
import re
import signal
import subprocess
import sys
import threading

import pytest
import raio
from nodes import Printer, Ticker
from raio import HOUR, MS, US, Action, InputPort, Node, OutputPort, Plugin, RustNode, Time
from raio import reaction, task


class HookLog(Plugin):
    """Prints each call of a hook."""

    def __init__(self, name: str = "plugin"):
        self.name = name

    def log(self, hook: str, *arguments):
        print(f"{self.name}: {hook}({', '.join(str(argument) for argument in arguments)})")

    def on_start(self, node):
        ports = (f"{port.kind} {port.name} with {port.serializers}" for port in node.ports)
        self.log("on_start", *ports)

    def on_input(self, port, timestamp, value_timestamp, value):
        self.log("on_input", port, timestamp, value_timestamp, pickle.loads(value))

    def on_action(self, port, timestamp, value):
        self.log("on_action", port, timestamp, pickle.loads(value))

    def on_close(self, port, timestamp):
        self.log("on_close", port, timestamp)

    def on_result(self, spawn, timestamp, value):
        self.log("on_result", spawn, timestamp, repr(pickle.loads(value)))

    def on_shutdown(self, timestamp):
        self.log("on_shutdown", timestamp)

    def on_end(self):
        self.log("on_end")


class Ping(Node):
    """Sends a count each millisecond and goes on without the reply, which is therefore late."""

    inp = InputPort[int]()
    out = OutputPort[int]()

    @task
    async def ping(self):
        for count in range(2):
            await raio.wait(1 * MS)
            self.out.set(count)
            await self.inp


class Pong(Node):
    """Replies to each count with the count plus 10, at the timestamp of the count."""

    inp = InputPort[int]()
    out = OutputPort[int]()

    @reaction(inp)
    def pong(self):
        self.out.set(self.inp.value + 10)


def test_a_plugin_gets_the_ports_of_its_node_then_each_value_of_an_input_and_its_closing(capfd):
    ping, pong = Ping(), Pong()
    raio.connect(ping.out, pong.inp)
    raio.connect(pong.out, ping.inp, maxwait=Time.ZERO)
    ping.plugin(HookLog())
    raio.run(ping, pong)
    # A late value is queued one microstep after the timestamp of the node, and keeps the
    # timestamp that it was sent for. Pong closes its output once Ping has finished, which is no
    # event of Ping.
    assert capfd.readouterr().out.splitlines() == [
        "plugin: on_start(input inp with ['pickle'], output out with ['pickle'])",
        "plugin: on_input(0, (1ms, 1), 1ms, 10)",
        "plugin: on_input(0, (2ms, 1), 2ms, 11)",
        "plugin: on_end()",
    ]


def test_a_plugin_gets_the_name_the_kind_and_the_serializers_of_each_port_of_its_node():
    class Ports(Plugin):
        def on_start(self, node):
            inp, out = node.ports
            assert inp == raio.PluginPort(name="inp", kind="input", serializers=["pickle"])
            assert (out.name, out.kind) == ("out", "output")
            # An output has the serializer of each of its connections.
            assert out.serializers == ["pickle", "test_plugins.Text"]

    ping, pong, printer = Ping(), Pong(), Printer()
    raio.connect(ping.out, pong.inp)
    raio.connect(pong.out, ping.inp, maxwait=Time.ZERO)
    raio.connect(ping.out, printer.inp, serializer=Text())
    ping.plugin(Ports())
    raio.run(ping, pong, printer)


class Text:
    """Sends a number as text."""

    def serialize(self, value):
        return str(value).encode()

    def deserialize(self, data):
        return int(data.decode())


class Reader(Node):
    """Prints each reading of its action and the closing of the action, as a plugin prints them."""

    readings = Action[int]()

    @task
    async def read(self):
        self.handled = threading.Event()
        threading.Thread(target=self.send_readings, daemon=True).start()
        async for reading in self.readings:
            print(f"node: on_action(0, {raio.now()}, {reading})")
            self.handled.set()
        print(f"node: on_close(0, {raio.now()})")

    def send_readings(self):
        for reading in (5, 6):
            self.handled.clear()
            self.readings.send(reading)
            self.handled.wait()  # The action closes while the task waits for its next reading.
        self.readings.close()


def test_a_plugin_gets_each_value_of_an_action_and_its_closing_before_the_node_handles_it(capfd):
    reader = Reader()
    reader.plugin(HookLog("node"))
    raio.run(reader)
    lines = capfd.readouterr().out.splitlines()
    assert lines[0] == "node: on_start(action readings with ['pickle'])"
    # The plugin gets each event before the node handles it, with the timestamp that the node
    # then sees.
    assert lines[1:7:2] == lines[2:7:2], lines
    assert lines[1].startswith("node: on_action(0, ") and lines[1].endswith(", 5)"), lines
    assert lines[3].endswith(", 6)") and lines[5].startswith("node: on_close(0, "), lines
    assert lines[7:] == ["node: on_end()"]


def test_the_plugins_of_a_node_are_called_in_the_order_in_which_they_were_added(capfd):
    reader = Reader()
    reader.plugin(HookLog("first"))
    reader.plugin(HookLog("second"))
    raio.run(reader)
    lines = [line for line in capfd.readouterr().out.splitlines() if not line.startswith("node: ")]
    assert len(lines) == 10, lines
    for first, second in zip(lines[::2], lines[1::2]):
        assert second == "second: " + first.removeprefix("first: ")


class ClosingTime(Plugin):
    """Keeps the timestamp at which a port closes, as the `on_close` hook gets it."""

    timestamp = None

    def on_close(self, port, timestamp):
        self.timestamp = timestamp


class ClosedReader(Node):
    """Reads whether its action has closed every 100 microseconds, and never waits for it."""

    readings = Action[int]()

    def __init__(self, closing_time: ClosingTime):
        self.closing_time = closing_time

    @task
    async def read(self):
        self.readings.close()
        while True:
            closing_timestamp = self.closing_time.timestamp
            is_closing_handled = closing_timestamp is not None and raio.now() >= closing_timestamp
            closed = self.readings.closed
            print(f"closed is {closed} and the closing is handled is {is_closing_handled}")
            if is_closing_handled:
                break
            await raio.wait(100 * US)


def test_a_port_that_no_task_waits_for_is_closed_from_the_timestamp_that_its_plugin_gets(capfd):
    # The plugin and the node are pickled together, so the node reads what its own plugin got.
    closing_time = ClosingTime()
    closed_reader = ClosedReader(closing_time)
    closed_reader.plugin(closing_time)
    raio.run(closed_reader)
    # The wall clock decides how often the task reads before the closing.
    assert sorted(set(capfd.readouterr().out.splitlines())) == [
        "closed is False and the closing is handled is False",
        "closed is True and the closing is handled is True",
    ]


async def square(number: int) -> int:
    return number * number


async def fail():
    raise ValueError("no square")


def test_a_plugin_gets_the_result_or_the_error_of_each_spawned_coroutine_by_its_number(capfd):
    class Squarer(Node):
        @task
        async def main(self):
            slow_square = raio.spawn(square(3), return_after=20 * MS)
            failure = raio.spawn(fail(), return_after=10 * MS)
            with pytest.raises(ValueError, match="no square"):
                await failure
            assert await slow_square == 9

    squarer = Squarer()
    squarer.plugin(HookLog())
    raio.run(squarer)
    # The results arrive in either order. A result is the pickle of a pair: whether the
    # coroutine returned, and what it returned or raised.
    assert sorted(capfd.readouterr().out.splitlines()) == [
        "plugin: on_end()",
        "plugin: on_result(0, 20ms, (True, 9))",
        "plugin: on_result(1, 10ms, (False, ValueError('no square')))",
        "plugin: on_start()",
    ]


async def make_lock():
    return threading.Lock()


class LockMaker(Node):
    """Gets a result that cannot be pickled."""

    @task
    async def main(self):
        lock = await raio.spawn(make_lock())
        print(f"got a {type(lock).__name__}")


def test_a_result_that_cannot_be_pickled_fails_a_node_that_has_a_plugin_and_no_other(capfd):
    raio.run(LockMaker())
    assert capfd.readouterr().out.splitlines() == ["got a lock"]

    lock_maker = LockMaker()
    lock_maker.plugin(Plugin())
    with pytest.raises(RuntimeError, match=r"node 1 \(LockMaker\) exited with status 1"):
        raio.run(lock_maker)
    refusal = "cannot pickle the result of a spawned coroutine: TypeError: cannot pickle"
    assert refusal in capfd.readouterr().err


class Stopper(Node):
    """Asks the app to shut down at 3ms, if it is to."""

    def __init__(self, stops: bool):
        self.stops = stops

    @task
    async def main(self):
        await raio.wait(3 * MS)
        if self.stops:
            raio.request_shutdown()
            await raio.wait(1 * HOUR)

    def shutdown(self):
        print(f"node: shut down at {raio.now()}")


def test_a_plugin_gets_the_timestamp_at_which_its_node_shuts_down_with_its_app(capfd):
    stopper = Stopper(stops=True)
    stopper.plugin(HookLog())
    raio.run(stopper)
    assert capfd.readouterr().out.splitlines() == [
        "plugin: on_start()",
        "plugin: on_shutdown((3ms, 1))",
        "node: shut down at (3ms, 1)",
        "plugin: on_end()",
    ]


def test_a_node_that_finishes_on_its_own_does_not_call_the_shutdown_hook(capfd):
    stopper = Stopper(stops=False)
    stopper.plugin(HookLog())
    raio.run(stopper)
    assert capfd.readouterr().out.splitlines() == [
        "plugin: on_start()",
        "node: shut down at 3ms",
        "plugin: on_end()",
    ]


class AdvanceLog(Plugin):
    """Prints what its node is at its start, and each timestamp that the node moves to with
    whether the wall clock of the node has reached it."""

    def on_start(self, node):
        mode = "fast-forward mode" if node.is_fast_forward else "real time"
        print(f"plugin: {node.name} {node.node_id} in {mode}")

    def on_advance(self, timestamp, wall_clock):
        direction = "behind" if wall_clock >= timestamp else "ahead"
        print(f"plugin: on_advance({timestamp}), {direction}")


def test_a_plugin_gets_each_timestamp_that_its_node_moves_to_before_the_node_handles_it(capfd):
    stopper = Stopper(stops=True)
    stopper.plugin(AdvanceLog())
    raio.run(stopper)
    # The shutdown timestamp is the last that the node moves to.
    assert capfd.readouterr().out.splitlines() == [
        "plugin: Stopper 1 in real time",
        "plugin: on_advance(3ms), behind",
        "plugin: on_advance((3ms, 1)), behind",
        "node: shut down at (3ms, 1)",
    ]


def test_a_plugin_of_an_app_in_fast_forward_mode_gets_timestamps_that_are_ahead_of_the_wall_clock(
    capfd,
):
    ticker = Ticker(1 * HOUR, 2)
    ticker.plugin(AdvanceLog())
    raio.run(Stopper(stops=False), ticker, fast_forward=True)
    lines = capfd.readouterr().out.splitlines()
    assert [line for line in lines if line.startswith("plugin: ")] == [
        "plugin: Ticker 2 in fast-forward mode",
        "plugin: on_advance(1h), ahead",
        "plugin: on_advance(2h), ahead",
    ]


def test_the_plugins_of_the_nodes_of_one_run_get_the_same_address_of_the_coordinator(capfd):
    class CoordinatorAddress(Plugin):
        def on_start(self, node):
            print(node.coordinator_endpoint)

    stoppers = [Stopper(stops=False), Stopper(stops=False)]
    for stopper in stoppers:
        stopper.plugin(CoordinatorAddress())
    raio.run(*stoppers)
    first, second = (line for line in capfd.readouterr().out.splitlines() if "node: " not in line)
    assert first == second and re.fullmatch(r"127\.0\.0\.1:\d+", first), first


def test_a_node_calls_into_python_at_a_timestamp_only_for_a_class_that_overrides_on_advance(capfd):
    class LookupLog(Plugin):
        """Prints each hook that the node looks up on it."""

        def __getattribute__(self, name):
            if name.startswith("on_"):
                print(f"plugin: lookup of {name}")
            return super().__getattribute__(name)

    stopper = Stopper(stops=False)
    stopper.plugin(LookupLog())
    raio.run(stopper)
    # The node moves to 3ms, and looks up no `on_advance` there.
    assert capfd.readouterr().out.splitlines() == [
        "plugin: lookup of on_start",
        "node: shut down at 3ms",
        "plugin: lookup of on_end",
    ]


WAITER = """
import sys

import raio
from raio import HOUR, Node, Plugin, task


class ShutdownLog(Plugin):
    def __init__(self, supplies_shutdown: bool):
        self.supplies_shutdown = supplies_shutdown

    def on_start(self, node):
        if self.supplies_shutdown:
            node.supply_events([("on_shutdown", 1 * HOUR)])

    def on_shutdown(self, timestamp):
        print(f"plugin: on_shutdown({timestamp})")


class Waiter(Node):
    @task
    async def main(self):
        print("started")
        await raio.wait(2 * HOUR)

    def shutdown(self):
        print(f"node: shut down at {raio.now()}")


waiter = Waiter()
waiter.plugin(ShutdownLog(supplies_shutdown="supplied" in sys.argv))
raio.run(waiter)
"""


def interrupt_waiter(tmp_path, *arguments) -> list[str]:
    """Send ^C to an app whose node waits, once the node has started. Return what it printed."""
    script = tmp_path / "waiter.py"
    script.write_text(WAITER)
    pipe = subprocess.PIPE
    command = [sys.executable, str(script), *arguments]
    # The app gets a process group of its own, as it has in a terminal.
    app = subprocess.Popen(command, stdout=pipe, stderr=pipe, text=True, start_new_session=True)
    lines = []
    while not lines or lines[-1] != "started":
        lines.append(app.stdout.readline().rstrip("\n"))
    os.killpg(app.pid, signal.SIGINT)
    printed, _ = app.communicate(timeout=30)
    assert app.returncode == -signal.SIGINT
    return lines + printed.splitlines()


def test_a_plugin_gets_the_timestamp_at_which_an_interrupt_shuts_its_node_down(tmp_path):
    started, hook, shutdown = interrupt_waiter(tmp_path)
    assert started == "started"
    timestamp = shutdown.removeprefix("node: shut down at ")
    assert hook == f"plugin: on_shutdown({timestamp})" and timestamp != shutdown


def test_an_interrupt_shuts_a_node_down_before_the_shutdown_that_a_plugin_supplied(tmp_path):
    supplied, started, hook, shutdown = interrupt_waiter(tmp_path, "supplied")
    assert (supplied, started) == ("plugin: on_shutdown(1h)", "started")
    timestamp = shutdown.removeprefix("node: shut down at ")
    assert hook == f"plugin: on_shutdown({timestamp})" and timestamp not in (shutdown, "1h")


def test_a_plugin_implements_only_the_hooks_that_it_uses(capfd):
    class Ender(Plugin):
        def on_end(self):
            print("the node ended")

    ping, pong = Ping(), Pong()
    raio.connect(ping.out, pong.inp)
    raio.connect(pong.out, ping.inp, maxwait=Time.ZERO)
    ping.plugin(Ender())
    raio.run(ping, pong)
    assert capfd.readouterr().out.splitlines() == ["the node ended"]


def test_an_error_that_a_hook_raises_stops_the_node(capfd):
    class Refuser(Plugin):
        def on_input(self, port, timestamp, value_timestamp, value):
            raise ValueError(f"no value at {timestamp}")

    ping, pong = Ping(), Pong()
    raio.connect(ping.out, pong.inp)
    raio.connect(pong.out, ping.inp, maxwait=Time.ZERO)
    ping.plugin(Refuser())
    with pytest.raises(RuntimeError, match=r"node 1 \(Ping\) exited with status 1"):
        raio.run(ping, pong)
    errors = capfd.readouterr().err
    assert "ValueError: no value at (1ms, 1)" in errors and "panicked" not in errors


def test_a_node_takes_only_a_plugin_and_a_rust_node_takes_its_plugins_in_its_own_program():
    with pytest.raises(TypeError, match="plugin takes an instance of raio.Plugin, got 'recorder'"):
        Ping().plugin("recorder")

    class Scale(RustNode):
        inp = InputPort[int]()

    refusal = "Scale is a Rust node, which takes its plugins in its own program"
    with pytest.raises(TypeError, match=refusal):
        Scale().plugin(HookLog())


class Supplier(Plugin):
    """Supplies the events of its node."""

    def __init__(self, name: str, events: list):
        self.name, self.events = name, events

    def __repr__(self):
        return self.name

    def on_start(self, node):
        node.supply_events(self.events)


async def compute() -> int:
    print("a coroutine of a supplied node ran")
    return 5


class Supplied(Node):
    """Prints each event that it gets, and forwards each value of its input."""

    inp = InputPort[int]()
    readings = Action[int]()
    out = OutputPort[int]()

    @task
    async def receive(self):
        async for value in self.inp:
            print(f"input {value} sent for {self.inp.timestamp} at {raio.now()}")
            self.out.set(value)
        print(f"input closed at {raio.now()}")

    @task
    async def read(self):
        # A node whose events a plugin supplies discards what its threads send.
        self.readings.send(99)
        async for reading in self.readings:
            print(f"reading {reading} at {raio.now()}")
        print(f"readings closed at {raio.now()}")

    @task
    async def compute(self):
        result = await raio.spawn(compute(), return_after=1 * HOUR, maxwait=1 * MS)
        print(f"result {result} at {raio.now()}")
        try:
            await raio.spawn(compute(), physical=True)
        except ValueError as error:
            print(f"error {error} at {raio.now()}")
        # A spawn without a supplied result never gets one.
        await raio.spawn(compute())
        print("a third result")

    def shutdown(self):
        print(f"shut down at {raio.now()}")


class Sink(Node):
    inp = InputPort[int]()

    @reaction(inp)
    def show(self):
        print(f"sink got {self.inp.value} at {raio.now()}")

    def shutdown(self):
        print(f"sink shut down at {raio.now()}")


def events():
    """One event of each kind for a `Supplied` node, a late value and the error of a coroutine."""
    return [
        ("on_input", 0, 1 * MS, 1 * MS, pickle.dumps(7)),
        ("on_input", 0, Time(2_000_000, 1), 1500 * US, pickle.dumps(8)),
        ("on_action", 1, 3 * MS, pickle.dumps(9)),
        ("on_result", 0, 4 * MS, pickle.dumps((True, 50))),
        ("on_result", 1, 4500 * US, pickle.dumps((False, ValueError("no result")))),
        ("on_close", 0, 5 * MS),
        ("on_close", 1, 6 * MS),
        ("on_shutdown", 7 * MS),
    ]


SUPPLIED_LINES = [
    "input 7 sent for 1ms at 1ms",
    "input 8 sent for 1500us at (2ms, 1)",
    "reading 9 at 3ms",
    "result 50 at 4ms",
    "error no result at 4500us",
    "input closed at 5ms",
    "readings closed at 6ms",
    "shut down at 7ms",
]
# The node asks its app to shut down at the timestamp of the supplied shutdown.
SINK_LINES = ["sink got 7 at 1ms", "sink got 8 at (2ms, 1)", "sink shut down at 7ms"]


def run_supplied(capfd, *plugins, **options):
    """Run a `Supplied` node with plugins between a ticker and a sink.

    Return what the node and its plugins printed, and what the sink printed.
    """
    ticker, supplied, sink = Ticker(1 * MS, 2), Supplied(), Sink()
    raio.connect(ticker.out, supplied.inp)
    raio.connect(supplied.out, sink.inp)
    for plugin in plugins:
        supplied.plugin(plugin)
    raio.run(ticker, supplied, sink, **options)
    captured = capfd.readouterr()
    assert captured.err == ""  # Python does not warn of the coroutines that did not run.
    lines = captured.out.splitlines()
    sink_lines = [line for line in lines if line.startswith("sink ")]
    return [line for line in lines if line not in sink_lines], sink_lines


@pytest.mark.parametrize("fast_forward", [False, True])
def test_a_node_gets_each_event_that_a_plugin_supplies_at_its_timestamp_and_no_other_event(
    capfd, fast_forward
):
    # The node gets neither the ticks nor the reading of its own thread, and its coroutines do
    # not run. The connection out of the node works as usual, and stays open until the app shuts
    # down.
    lines = run_supplied(capfd, Supplier("supplier", events()), fast_forward=fast_forward)
    assert lines == (SUPPLIED_LINES, SINK_LINES)


def test_the_plugins_of_a_node_get_each_event_that_a_plugin_supplies_at_the_start_of_the_node(
    capfd,
):
    lines, _ = run_supplied(capfd, HookLog(), Supplier("supplier", events()), fast_forward=True)
    ports = "input inp with ['pickle'], action readings with ['pickle'], "
    assert lines[:9] == [
        f"plugin: on_start({ports}output out with ['pickle'])",
        "plugin: on_input(0, 1ms, 1ms, 7)",
        "plugin: on_input(0, (2ms, 1), 1500us, 8)",
        "plugin: on_action(1, 3ms, 9)",
        "plugin: on_result(0, 4ms, (True, 50))",
        "plugin: on_result(1, 4500us, (False, ValueError('no result')))",
        "plugin: on_close(0, 5ms)",
        "plugin: on_close(1, 6ms)",
        "plugin: on_shutdown(7ms)",
    ]
    assert lines[9:] == SUPPLIED_LINES + ["plugin: on_end()"]


def test_two_plugins_that_supply_the_events_of_one_node_stop_it_at_its_start(capfd):
    stopper = Stopper(stops=False)
    stopper.plugin(Supplier("the first supplier", []))
    stopper.plugin(Supplier("the second supplier", []))
    with pytest.raises(RuntimeError, match=r"node 1 \(Stopper\) exited with status 1"):
        raio.run(stopper)
    refusal = "the first supplier and the second supplier both supply the events of the node"
    assert refusal in capfd.readouterr().err


def test_an_event_that_names_no_hook_stops_the_node_at_its_start(capfd):
    stopper = Stopper(stops=False)
    stopper.plugin(Supplier("supplier", [("on_end",)]))
    with pytest.raises(RuntimeError, match=r"node 1 \(Stopper\) exited with status 1"):
        raio.run(stopper)
    refusal = "ValueError: `on_end` is not a hook whose events a plugin supplies"
    assert refusal in capfd.readouterr().err
