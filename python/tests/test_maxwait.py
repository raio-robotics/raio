import time

import pytest
import raio
from nodes import Printer, Ticker, lines
from raio import HOUR, MS, InputPort, Node, OutputPort, Time, reaction, task


class Ping(Node):
    """Sends a count each millisecond and forwards the count and the reply to it."""

    inp = InputPort[int]()
    out = OutputPort[int]()
    forwarded = OutputPort[int]()

    @task
    async def ping(self):
        for count in range(2):
            await raio.wait(1 * MS)
            self.out.set(count)
            self.forwarded.set(count)
            reply = await self.inp
            late = self.inp.timestamp < raio.now()
            print(f"ping got {reply} of {self.inp.timestamp} at {raio.now()}, late {late}")
            self.forwarded.set(reply)


class Pong(Node):
    """Replies to each count with the count plus 10, at the timestamp of the count."""

    inp = InputPort[int]()
    out = OutputPort[int]()

    @reaction(inp)
    def pong(self):
        self.out.set(self.inp.value + 10)


def late_replies(maxwait: Time = Time.ZERO):
    """Make a loop without a delay, in which Ping goes on without Pong, so every reply is late."""
    ping, pong = Ping(), Pong()
    raio.connect(ping.out, pong.inp)
    raio.connect(pong.out, ping.inp, maxwait=maxwait)
    return ping, pong


def test_a_loop_without_a_delay_makes_progress_with_a_maxwait_and_each_value_over_it_is_late(capfd):
    # Pong replies to a count only once Ping has gone on to send it, however long Ping waits.
    raio.run(*late_replies(maxwait=1 * MS))
    assert capfd.readouterr().out.splitlines() == [
        "ping got 10 of 1ms at (1ms, 1), late True",
        "ping got 11 of 2ms at (2ms, 1), late True",
    ]


def test_a_late_value_keeps_its_timestamp_and_is_handled_one_microstep_after_the_current_one(capfd):
    raio.run(*late_replies())
    assert capfd.readouterr().out.splitlines() == [
        "ping got 10 of 1ms at (1ms, 1), late True",
        "ping got 11 of 2ms at (2ms, 1), late True",
    ]


def test_a_node_forwards_late_values_over_a_connection_with_a_delay(capfd):
    ping, pong, printer = *late_replies(), Printer()
    raio.connect(ping.forwarded, printer.inp, delay=10 * MS)
    raio.run(ping, pong, printer)
    # The delay keeps the microstep, so a count and the reply to it arrive at two timestamps.
    assert [line for line in lines(capfd) if line.startswith("printer")] == [
        "printer got 0 at 11ms",
        "printer got 1 at 12ms",
        "printer got 10 at (11ms, 1)",
        "printer got 11 at (12ms, 1)",
    ]


def test_a_value_that_arrives_before_the_maxwait_ends_is_handled_at_its_timestamp(capfd):
    ticker, printer = Ticker(1 * MS, 3), Printer()
    raio.connect(ticker.out, printer.inp, maxwait=HOUR)
    raio.run(ticker, printer)
    assert lines(capfd) == [f"printer got {i} at {i + 1}ms" for i in range(3)]


def test_a_maxwait_combines_with_a_delay(capfd):
    ticker, printer = Ticker(1 * MS, 2), Printer()
    raio.connect(ticker.out, printer.inp, maxwait=HOUR, delay=10 * MS)
    raio.run(ticker, printer)
    assert lines(capfd) == ["printer got 0 at 11ms", "printer got 1 at 12ms"]


class Planner(Node):
    """Sends a plan at `plan_at`, after it has blocked its process for `busy_seconds`."""

    out = OutputPort[str]()

    def __init__(self, busy_seconds: float, plan_at: Time = 1 * MS):
        self.busy_seconds, self.plan_at = busy_seconds, plan_at

    @task
    async def plan(self):
        await raio.wait(self.plan_at)
        time.sleep(self.busy_seconds)
        self.out.set("plan")


class Controller(Node):
    """Prints each plan, the timestamp that it was sent for, and whether it is late."""

    slow = InputPort[str]()
    fast = InputPort[str]()

    @task
    async def control(self):
        print(f"control at {await raio.wait(1 * MS)}")

    @reaction(slow)
    def show_slow(self):
        print(f"slow plan of {self.slow.timestamp}, late {self.slow.timestamp < raio.now()}")

    @reaction(fast)
    def show_fast(self):
        print(f"fast plan of {self.fast.timestamp}, late {self.fast.timestamp < raio.now()}")


def test_a_node_waits_for_each_sender_no_longer_than_the_maxwait_of_its_connection(capfd):
    slow, fast, controller = Planner(0.5), Planner(0), Controller()
    raio.connect(slow.out, controller.slow, maxwait=Time.ZERO)
    raio.connect(fast.out, controller.fast)
    raio.run(slow, fast, controller)
    # The controller waited for the fast planner without limit and for the slow one not at all.
    assert capfd.readouterr().out.splitlines() == [
        "control at 1ms",
        "fast plan of 1ms, late False",
        "slow plan of 1ms, late True",
    ]


def test_in_fast_forward_mode_a_maxwait_has_no_effect_on_a_python_node(capfd):
    slow, fast, controller = Planner(0.5), Planner(0), Controller()
    raio.connect(slow.out, controller.slow, maxwait=Time.ZERO)
    raio.connect(fast.out, controller.fast)
    raio.run(slow, fast, controller, fast_forward=True)
    # The controller waited for the slow planner without limit, so no plan is late.
    assert capfd.readouterr().out.splitlines() == [
        "control at 1ms",
        "slow plan of 1ms, late False",
        "fast plan of 1ms, late False",
    ]


def test_a_connection_without_a_maxwait_takes_that_of_the_node_it_leads_to(capfd):
    slow, fast, controller = Planner(0.5), Planner(0), Controller()
    controller.maxwait(Time.ZERO)
    raio.connect(slow.out, controller.slow)
    raio.connect(fast.out, controller.fast, maxwait=HOUR)
    raio.run(slow, fast, controller)
    # The controller did not wait for the slow planner, whose connection has no maxwait.
    assert capfd.readouterr().out.splitlines() == [
        "control at 1ms",
        "fast plan of 1ms, late False",
        "slow plan of 1ms, late True",
    ]


def test_a_connection_with_a_maxwait_keeps_it_when_its_node_has_another(capfd):
    slow, fast, controller = Planner(0.5), Planner(0), Controller()
    controller.maxwait(Time.ZERO)
    raio.connect(slow.out, controller.slow, maxwait=HOUR)
    raio.connect(fast.out, controller.fast, maxwait=HOUR)
    raio.run(slow, fast, controller)
    assert capfd.readouterr().out.splitlines() == [
        "control at 1ms",
        "slow plan of 1ms, late False",
        "fast plan of 1ms, late False",
    ]


def test_a_connection_does_not_take_the_maxwait_of_the_node_it_comes_from(capfd):
    slow, fast, controller = Planner(0.5), Planner(0), Controller()
    slow.maxwait(Time.ZERO)
    fast.maxwait(Time.ZERO)
    raio.connect(slow.out, controller.slow)
    raio.connect(fast.out, controller.fast)
    raio.run(slow, fast, controller)
    # The controller waited for both planners without limit, so no plan is late.
    assert capfd.readouterr().out.splitlines() == [
        "control at 1ms",
        "slow plan of 1ms, late False",
        "fast plan of 1ms, late False",
    ]


class Stopper(Node):
    """Asks at 1ms for a shutdown 600ms later, and prints each plan that it handles."""

    inp = InputPort[str]()

    @task
    async def stop(self):
        await raio.wait(1 * MS)
        raio.request_shutdown_after(600 * MS)

    @reaction(inp)
    def show(self):
        print(f"plan of {self.inp.timestamp}")

    def shutdown(self):
        print(f"shut down at {raio.now()}")


def test_a_late_value_that_arrives_after_the_shutdown_of_its_receiver_is_not_handled(capfd):
    # The planner sends its plan of 500ms when the wall clock is at 1s. The stopper does not
    # wait for it, so it has shut down by then, at 601ms.
    planner, stopper = Planner(0.5, plan_at=500 * MS), Stopper()
    raio.connect(planner.out, stopper.inp, maxwait=Time.ZERO)
    raio.run(planner, stopper)
    assert capfd.readouterr().out.splitlines() == ["shut down at 601ms"]


def test_a_maxwait_is_a_time_of_zero_or_more():
    ticker, printer = Ticker(1 * MS, 1), Printer()
    with pytest.raises(ValueError, match="a connection maxwait is a Time of zero or more"):
        raio.connect(ticker.out, printer.inp, maxwait=-1 * MS)
    with pytest.raises(ValueError, match="a connection maxwait is a Time of zero or more"):
        raio.connect(ticker.out, printer.inp, maxwait=10)


def test_a_physical_connection_takes_no_maxwait(capfd):
    ticker, printer = Ticker(1 * MS, 1), Printer()
    raio.connect(ticker.out, printer.inp, maxwait=1 * MS, physical=True)
    refusal = "input port 0 of node 2 has a physical connection with a maxwait; it takes none"
    with pytest.raises(ValueError, match=refusal):
        raio.run(ticker, printer)
    capfd.readouterr()


def test_a_node_maxwait_is_a_time_of_zero_or_more():
    printer = Printer()
    with pytest.raises(ValueError, match="a node maxwait is a Time of zero or more"):
        printer.maxwait(-1 * MS)
    with pytest.raises(ValueError, match="a node maxwait is a Time of zero or more"):
        printer.maxwait(10)


def test_a_physical_connection_does_not_take_the_maxwait_of_its_node(capfd):
    ticker, printer = Ticker(1 * MS, 1), Printer()
    printer.maxwait(1 * MS)
    raio.connect(ticker.out, printer.inp, physical=True)
    # The app starts, which it does not when a physical connection has a maxwait.
    raio.run(ticker, printer)
    assert len(lines(capfd)) == 1


def test_a_task_cannot_ask_whether_the_current_timestamp_came_from_the_wall_clock():
    assert not hasattr(raio, "is_physical")
