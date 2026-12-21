from __future__ import annotations

import time

import pytest
import raio
from raio import HOUR, MS, InputPort, Node, OutputPort, Time, reaction, task
from nodes import lines


class Endless(Node):
    out = OutputPort[int]()

    def __init__(self, stop_at: int, delay: Time | None):
        self.stop_at, self.delay = stop_at, delay

    @task
    async def tick(self):
        count = 0
        while True:
            await raio.wait(1 * MS)
            self.out.set(count)
            if count == self.stop_at and self.delay is None:
                raio.request_shutdown()
            elif count == self.stop_at:
                raio.request_shutdown_after(self.delay)
            count += 1

    def shutdown(self):
        print(f"ticker shut down at {raio.now()}")


class Sink(Node):
    inp = InputPort[int]()

    @reaction(inp)
    def show(self):
        print(f"sink got {self.inp.value} at {self.inp.timestamp}")

    def shutdown(self):
        print(f"sink shut down at {raio.now()}")


def test_a_requested_shutdown_stops_every_node_at_one_timestamp(capfd):
    ticker, sink = Endless(1, None), Sink()
    raio.connect(ticker.out, sink.inp)
    raio.run(ticker, sink)
    assert lines(capfd) == [
        "sink got 0 at 1ms",
        "sink got 1 at 2ms",
        "sink shut down at (2ms, 1)",  # A microstep after the timestamp of the request.
        "ticker shut down at (2ms, 1)",
    ]


def test_a_shutdown_can_be_requested_for_a_later_timestamp(capfd):
    ticker, sink = Endless(0, 20 * MS), Sink()
    raio.connect(ticker.out, sink.inp)
    raio.run(ticker, sink)
    captured = capfd.readouterr()
    # The ticker asked at 1ms for a shutdown at 21ms. The tasks run on until the shutdown, where
    # none of them runs.
    ticks = [f"sink got {count} at {count + 1}ms" for count in range(20)]
    shutdowns = ["sink shut down at 21ms", "ticker shut down at 21ms"]
    assert sorted(captured.out.splitlines()) == sorted(ticks + shutdowns)
    assert captured.err == ""


class Asker(Node):
    """Asks at 1ms for a shutdown, once it has kept its thread busy for `busy_seconds`."""

    def __init__(self, name: str, busy_seconds: float, delay: Time | None):
        self.name, self.busy_seconds, self.delay = name, busy_seconds, delay

    @task
    async def main(self):
        await raio.wait(1 * MS)
        time.sleep(self.busy_seconds)
        if self.delay is None:
            raio.request_shutdown()
        else:
            raio.request_shutdown_after(self.delay)

    def shutdown(self):
        print(f"{self.name} shut down at {raio.now()}")


class Clock(Node):
    """Has a timer at 50ms and none in the hour after it."""

    @task
    async def main(self):
        await raio.wait(50 * MS)
        await raio.wait(1 * HOUR)

    def shutdown(self):
        print(f"clock shut down at {raio.now()}")


def test_an_app_with_one_node_shuts_down_at_the_requested_timestamp(capfd):
    raio.run(Asker("node", 0, 20 * MS))
    captured = capfd.readouterr()
    assert captured.out.splitlines() == ["node shut down at 21ms"]
    assert captured.err == ""


def test_the_first_request_gives_the_timestamp_of_the_shutdown_when_two_nodes_ask(capfd):
    # The second node is busy when the coordinator asks it for the shutdown at 21ms: it asks for
    # one at 51ms before it reads the question.
    raio.run(Asker("first", 0, 20 * MS), Asker("second", 0.5, 50 * MS))
    captured = capfd.readouterr()
    assert sorted(captured.out.splitlines()) == [
        "first shut down at 21ms",
        "second shut down at 21ms",
    ]
    assert captured.err == ""


def test_a_node_past_the_requested_timestamp_makes_the_shutdown_later_with_a_warning(capfd):
    # The asker is at 1ms for half a second, and the clock, which does not wait for it, is at
    # 50ms when the coordinator asks it for the shutdown at 21ms.
    raio.run(Asker("asker", 0.5, 20 * MS), Clock())
    captured = capfd.readouterr()
    assert sorted(captured.out.splitlines()) == [
        "asker shut down at (50ms, 1)",
        "clock shut down at (50ms, 1)",
    ]
    assert captured.err == (
        "warning: the app shuts down at (50ms, 1) and not at 21ms as requested: "
        "node 2 was at or past 21ms when it was asked\n"
    )


def test_a_shutdown_requested_without_a_delay_gives_no_warning_when_it_is_later(capfd):
    # The asker asks for a shutdown at (1ms, 1), and the clock is at 50ms.
    raio.run(Asker("asker", 0.5, None), Clock())
    captured = capfd.readouterr()
    assert sorted(captured.out.splitlines()) == [
        "asker shut down at (50ms, 1)",
        "clock shut down at (50ms, 1)",
    ]
    assert captured.err == ""


class Brief(Node):
    @task
    async def main(self):
        print(f"task ends at {await raio.wait(1 * MS)}")
        try:
            raio.request_shutdown_after(Time.ZERO)
        except ValueError as error:
            print(error)

    def shutdown(self):
        print(f"shut down at {raio.now()}")


def test_a_node_that_finishes_on_its_own_shuts_down_at_its_last_timestamp(capfd):
    raio.run(Brief())
    assert capfd.readouterr().out.splitlines() == [
        "task ends at 1ms",
        "request_shutdown_after needs a positive Time, such as 500 * MS",
        "shut down at 1ms",
    ]


def test_a_node_that_fails_makes_the_others_shut_down(capfd):
    class Faulty(Node):
        inp = InputPort[int]()

        @reaction(inp)
        def fail(self):
            raise ValueError("broken")

    ticker, faulty = Endless(-1, None), Faulty()  # This ticker never asks for a shutdown.
    raio.connect(ticker.out, faulty.inp)
    with pytest.raises(RuntimeError, match=r"node 2 \(Faulty\) exited with status 1"):
        raio.run(ticker, faulty)
    assert "ticker shut down at" in capfd.readouterr().out


def test_a_node_that_stops_responding_is_given_up_on(capfd):
    class Stuck(Node):
        @task
        async def main(self):
            await raio.wait(1 * MS)
            time.sleep(3600)  # A task that blocks its thread keeps the node's heartbeat back.

    with pytest.raises(RuntimeError, match=r"node 2 \(Stuck\) stopped responding"):
        raio.run(Endless(-1, None), Stuck())
    assert "ticker shut down at" in capfd.readouterr().out


def test_an_error_in_shutdown_fails_the_app(capfd):
    class Faulty(Node):
        @task
        async def main(self):
            await raio.wait(1 * MS)

        def shutdown(self):
            raise ValueError("broken")

    with pytest.raises(RuntimeError, match=r"node 1 \(Faulty\) exited with status 1"):
        raio.run(Faulty())
    assert "ValueError: broken" in capfd.readouterr().err
