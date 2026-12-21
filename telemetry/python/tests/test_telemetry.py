import os
import re
import signal
import threading
import time
from pathlib import Path

import pytest
import raio
from conftest import lag_timestamps, lines_after
from raio import HOUR, MS, InputPort, Node, OutputPort, PluginPort, Time, reaction, task
from raio_record import Recorder, Replayer
from raio_record import _rs as record_rs
from raio_telemetry import Telemetry, _rs


class Ticker(Node):
    """Sends a count each `period`, three times, and prints it."""

    out = OutputPort[int]()

    def __init__(self, period: Time = 1 * MS):
        self.period = period

    @task
    async def tick(self):
        for count in (1, 2, 3):
            await raio.wait(self.period)
            self.out.set(count)
            print(f"count {count} at {raio.now()}")


COUNT_LINES = ["count 1 at 1ms", "count 2 at 2ms", "count 3 at 3ms"]
# What a node writes to its standard error when no viewer answers at an address.
NO_VIEWER = "raio_telemetry: no viewer answers at {}, so the lag of Ticker 1 is not shown\n"


def test_the_viewer_gets_the_lag_of_a_node_at_each_timestamp_that_the_node_moves_to(viewer):
    ticker = Ticker()
    ticker.plugin(Telemetry(viewer=viewer.address))
    raio.run(ticker)
    received = viewer.received()
    (recording,) = lines_after(received, "recording ")
    assert re.fullmatch(r"127\.0\.0\.1:\d+ of raio", recording), recording
    assert lines_after(received, "line ") == [r"/lag/Ticker\ 1 named Ticker 1"]
    assert lag_timestamps(received, r"Ticker\ 1") == ["1ms", "2ms", "3ms"]


def test_the_nodes_of_one_run_are_the_lines_of_one_plot_in_one_recording(viewer):
    tickers = [Ticker(), Ticker()]
    for ticker in tickers:
        ticker.plugin(Telemetry(viewer=viewer.address))
    raio.run(*tickers)
    received = viewer.received()
    # Each node names the recording and the layout: one plot of every line below `/lag`.
    first_recording, second_recording = lines_after(received, "recording ")
    assert first_recording == second_recording
    assert lines_after(received, "view ") == ["TimeSeries named Lag in milliseconds of /lag"] * 2
    assert lines_after(received, "layout ") == ["made active: true, default: true"] * 2
    line_names = [r"/lag/Ticker\ 1 named Ticker 1", r"/lag/Ticker\ 2 named Ticker 2"]
    assert sorted(lines_after(received, "line ")) == line_names
    for line_name in (r"Ticker\ 1", r"Ticker\ 2"):
        assert lag_timestamps(received, line_name) == ["1ms", "2ms", "3ms"]


def test_an_app_in_fast_forward_mode_shows_nothing(viewer, capfd):
    ticker = Ticker(1 * HOUR)
    ticker.plugin(Telemetry(viewer=viewer.address))
    raio.run(ticker, fast_forward=True)
    printed = capfd.readouterr().out.splitlines()
    assert printed == ["count 1 at 1h", "count 2 at 2h", "count 3 at 3h"]
    assert viewer.received() == []


def test_without_an_address_the_plugin_sends_to_the_default_address_of_rerun_on_this_machine():
    assert repr(Telemetry()) == "Telemetry(viewer='127.0.0.1:9876')"


def test_the_lag_of_a_node_is_its_wall_clock_minus_its_timestamp_in_milliseconds(viewer):
    lag_line = _rs.LagLine.connect(viewer.address, "Ticker", 1, "run")
    lag_line.add(10 * MS, 35 * MS)
    lag_line.finish()
    assert lines_after(viewer.received(), r"/lag/Ticker\ 1 at ") == ["timestamp 10ms: 25"]


def test_a_node_whose_viewer_does_not_run_says_so_once_and_runs_as_without_the_plugin(capfd):
    viewer_address = "127.0.0.1:1"  # Nothing listens at the port of TCPMUX.
    ticker = Ticker()
    ticker.plugin(Telemetry(viewer=viewer_address))
    raio.run(ticker)
    printed = capfd.readouterr()
    assert printed.out.splitlines() == COUNT_LINES
    assert printed.err == NO_VIEWER.format(viewer_address)


def test_a_host_name_that_the_lookup_does_not_find_counts_as_no_viewer(capfd):
    viewer_address = "viewer.invalid:9876"  # No name ends in `invalid`.
    assert _rs.LagLine.connect(viewer_address, "Ticker", 1, "run") is None
    assert capfd.readouterr().err == NO_VIEWER.format(viewer_address)


def test_an_address_that_is_no_host_with_a_port_stops_the_node(capfd):
    ticker = Ticker()
    ticker.plugin(Telemetry(viewer="viewer"))
    with pytest.raises(RuntimeError, match=r"node 1 \(Ticker\) exited with status 1"):
        raio.run(ticker)
    refusal = "ValueError: `viewer` is not the address of a viewer: invalid socket address"
    assert refusal in capfd.readouterr().err


class PausedTicker(Ticker):
    """Waits after its first count until the test has ended the viewer."""

    def __init__(self, directory: Path):
        super().__init__()
        self.directory = directory

    @task
    async def pause(self):
        await raio.wait(1 * MS)
        (self.directory / "counted").touch()
        while not (self.directory / "viewer_ended").exists():
            time.sleep(0.001)


def test_a_node_runs_on_when_its_viewer_has_ended(viewer, tmp_path, capfd):
    def end_viewer():
        while not (tmp_path / "counted").exists():
            time.sleep(0.001)
        viewer.program.kill()
        viewer.program.wait()
        (tmp_path / "viewer_ended").touch()

    # A daemon, so that a node that fails before its first count does not keep pytest waiting.
    threading.Thread(target=end_viewer, daemon=True).start()
    ticker = PausedTicker(tmp_path)
    ticker.plugin(Telemetry(viewer=viewer.address))
    raio.run(ticker)
    # The values of the two counts that follow the end of the viewer are dropped.
    printed = capfd.readouterr()
    assert printed.out.splitlines() == COUNT_LINES and printed.err == ""


def test_a_viewer_that_takes_no_value_does_not_keep_a_node_from_its_end(viewer):
    lag_line = _rs.LagLine.connect(viewer.address, "Ticker", 1, "run")
    os.kill(viewer.program.pid, signal.SIGSTOP)
    lag_line.add(1 * MS, 1 * MS)
    # The node waits a second for the viewer to take the value, and then ends without it.
    lag_line.finish()
    os.kill(viewer.program.pid, signal.SIGCONT)
    viewer.received()


def test_a_node_that_measures_as_fast_as_it_can_does_not_wait_for_its_thread(viewer):
    lag_line = _rs.LagLine.connect(viewer.address, "Ticker", 1, "run")
    # 4096 values can wait. The values that find as many waiting are dropped, which the test
    # of the Rust crate shows; a loop in Python is not always faster than the thread.
    for count in range(1_000_000):
        timestamp = Time(count)
        lag_line.add(timestamp, timestamp)
    lag_line.finish()

    timestamps = lag_timestamps(viewer.received(), r"Ticker\ 1")
    assert timestamps[:4096] == [str(Time(count)) for count in range(4096)]


class Counter(Node):
    """Prints each count that arrives."""

    count = InputPort[int]()

    @reaction(count)
    def show(self):
        print(f"got {self.count.value} at {raio.now()}")


def run_counter_app(viewer, recording_plugin) -> list[str]:
    """Run a ticker and a counter that gets its counts, the counter with a plugin that records
    or replays it and with `Telemetry`. Return what the viewer received."""
    ticker, counter = Ticker(), Counter()
    raio.connect(ticker.out, counter.count)
    counter.plugin(recording_plugin)
    counter.plugin(Telemetry(viewer=viewer.address))
    raio.run(ticker, counter)
    return viewer.received()


def test_a_recording_has_no_lag_and_a_replayed_node_shows_the_lag_of_the_replay(
    start_viewer, tmp_path, capfd
):
    recording_path = tmp_path / "counter.recording"
    counter_lines = ["got 1 at 1ms", "got 2 at 2ms", "got 3 at 3ms"]

    # The node moves to the timestamp of each count, and to the one of the closing.
    recorded = run_counter_app(start_viewer(), Recorder(recording_path))
    assert sorted(capfd.readouterr().out.splitlines()) == COUNT_LINES + counter_lines
    recorded_timestamps = lag_timestamps(recorded, r"Counter\ 2")
    assert recorded_timestamps[:3] == ["1ms", "2ms", "3ms"] and len(recorded_timestamps) == 4

    # The recording holds the three counts and the closing of the port, and nothing else.
    ports = [PluginPort(name="count", kind="input", serializers=["pickle"])]
    events = record_rs.read_events(recording_path, ports)
    assert [event[0] for event in events] == ["on_input", "on_input", "on_input", "on_close"]

    # The viewer of the replay gets a value for each timestamp of the replayed node.
    replayed = run_counter_app(start_viewer(), Replayer(recording_path))
    assert sorted(capfd.readouterr().out.splitlines()) == COUNT_LINES + counter_lines
    assert lag_timestamps(replayed, r"Counter\ 2") == recorded_timestamps
