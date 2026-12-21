import asyncio
import atexit
import os
import signal
import subprocess
import sys
import threading
import time

import pytest
import raio
from raio import MS, Action, InputPort, Node, OutputPort, S, Time, reaction, task


async def add(first: int, second: int) -> int:
    """Work that takes long enough for a node that does not wait for it to go on."""
    await asyncio.sleep(0.05)
    return first + second


async def add_once_released(release: threading.Event, first: int, second: int) -> int:
    release.wait()
    return first + second


def run_task(body, **options):
    """Run a node whose one task is `body`."""

    class Worker(Node):
        @task
        async def main(self):
            await body()

    raio.run(Worker(), **options)


def test_spawn_starts_the_coroutine_at_the_call_and_not_when_its_result_is_awaited(capfd):
    async def tell(started: threading.Event):
        started.set()

    async def body():
        started = threading.Event()
        told = raio.spawn(tell(started))
        print("started", started.wait(timeout=30), "done", told.done())
        await told
        print("done", told.done())

    run_task(body)
    assert capfd.readouterr().out.splitlines() == ["started True done False", "done True"]


def test_an_asyncio_event_loop_runs_a_spawned_coroutine_on_another_thread(capfd):
    async def add_twice():
        sums = await asyncio.gather(add(1, 2), add(3, 4))
        return sums, threading.current_thread() is threading.main_thread()

    async def body():
        print(await raio.spawn(add_twice()))

    run_task(body)
    assert capfd.readouterr().out.splitlines() == ["([3, 7], False)"]


def test_a_task_continues_at_the_timestamp_of_the_call_plus_return_after(capfd):
    async def body():
        print("sum", await raio.spawn(add(1, 2)), "at", raio.now())
        await raio.wait(1 * S)
        print("sum", await raio.spawn(add(3, 4), return_after=20 * MS), "at", raio.now())

    run_task(body)
    # The work takes 50ms, and the second result is for 20ms after the call.
    assert capfd.readouterr().out.splitlines() == ["sum 3 at 0ns", "sum 7 at 1020ms"]


class Released(Node):
    """Spawns work that ends only once the node has gone on to 1ms without its result."""

    def __init__(self, **options):
        self.options = options

    @task
    async def main(self):
        release = threading.Event()
        added = raio.spawn(add_once_released(release, 1, 2), **self.options)
        print("timer at", await raio.wait(1 * MS))
        release.set()
        print("sum", await added, "at", raio.now(), "which is after 1ms:", raio.now() > 1 * MS)


def test_without_return_after_and_maxwait_the_node_never_waits_and_handles_the_result_late(capfd):
    raio.run(Released(maxwait=Time.ZERO))
    # The result is for timestamp zero. The node handles it one microstep after its current one.
    printed = capfd.readouterr().out.splitlines()
    assert printed == ["timer at 1ms", "sum 3 at (1ms, 1) which is after 1ms: True"]


def test_without_return_after_and_maxwait_a_result_is_on_time_while_the_node_handles_the_call(
    capfd,
):
    async def immediate():
        return 3

    async def body():
        await raio.wait(1 * MS)
        added = raio.spawn(immediate(), maxwait=Time.ZERO)
        time.sleep(0.5)  # The task still runs at 1ms when the result arrives.
        print("sum", await added, "at", raio.now())

    run_task(body)
    assert capfd.readouterr().out.splitlines() == ["sum 3 at 1ms"]


def test_the_node_handles_the_timestamp_of_a_result_only_once_it_has_the_result(capfd):
    class Waiter(Node):
        @task
        async def main(self):
            print("sum", await raio.spawn(add(1, 2), return_after=1 * MS), "at", raio.now())

        @task
        async def timer(self):
            print("timer at", await raio.wait(2 * MS))

    raio.run(Waiter())
    # The work takes 50ms, and the timer at 2ms runs only after the result for 1ms.
    assert capfd.readouterr().out.splitlines() == ["sum 3 at 1ms", "timer at 2ms"]


def test_in_fast_forward_mode_a_maxwait_has_no_effect_on_a_spawn(capfd):
    class Waiter(Node):
        @task
        async def main(self):
            print("sum", await raio.spawn(add(1, 2), maxwait=Time.ZERO), "at", raio.now())

        @task
        async def timer(self):
            print("timer at", await raio.wait(1 * MS))

    raio.run(Waiter(), fast_forward=True)
    # The node waited for the result without limit, so the result is on time.
    assert capfd.readouterr().out.splitlines() == ["sum 3 at 0ns", "timer at 1ms"]


def test_a_physical_result_gets_the_wall_clock_at_its_arrival_and_the_node_never_waits(capfd):
    raio.run(Released(physical=True))
    printed = capfd.readouterr().out.splitlines()
    # The node was at 1ms when the result arrived, and the wall clock was past that. A late
    # result would be at (1ms, 1).
    assert printed[0] == "timer at 1ms"
    assert printed[1].startswith("sum 3 at ") and "(1ms, 1)" not in printed[1]
    assert printed[1].endswith("which is after 1ms: True")


def test_a_node_does_not_promise_the_result_of_a_call_made_at_a_wall_clock_timestamp(capfd):
    class Sensor(Node):
        readings = Action[int]()
        out = OutputPort[int]()

        @task
        async def forward(self):
            threading.Thread(target=self.read, daemon=True).start()
            # Each reading has a timestamp from the wall clock, which the node could not promise.
            async for reading in self.readings:
                self.out.set(await raio.spawn(add(reading, reading), return_after=10 * MS))

        def read(self):
            for reading in (1, 2, 3):
                time.sleep(0.05)
                self.readings.send(reading)
            self.readings.close()

    class Printer(Node):
        inp = InputPort[int]()

        @reaction(inp)
        def show(self):
            print("printer got", self.inp.value)

    sensor, printer = Sensor(), Printer()
    raio.connect(sensor.out, printer.inp)
    raio.run(sensor, printer)
    printed = capfd.readouterr().out.splitlines()
    assert printed == ["printer got 2", "printer got 4", "printer got 6"]


def test_a_physical_spawn_takes_no_return_after_and_no_maxwait(capfd):
    async def body():
        for options in [{"return_after": Time.ZERO}, {"maxwait": 1 * MS}]:
            work = add(1, 2)
            try:
                raio.spawn(work, physical=True, **options)
            except ValueError as error:
                print(error)
            work.close()

    run_task(body)
    refusal = "a physical spawn takes no return_after and no maxwait"
    assert capfd.readouterr().out.splitlines() == [refusal, refusal]


def test_spawn_takes_only_a_coroutine(capfd):
    async def body():
        try:
            raio.spawn(42)
        except TypeError as error:
            print(error)

    run_task(body)
    assert capfd.readouterr().out.splitlines() == ["42 is not a coroutine"]


def test_return_after_and_maxwait_are_zero_or_more(capfd):
    async def body():
        for options in [{"return_after": Time.ZERO - 1 * MS}, {"maxwait": Time.ZERO - 1 * MS}]:
            work = add(1, 2)
            try:
                raio.spawn(work, **options)
            except ValueError as error:
                print(error)
            work.close()

    run_task(body)
    assert capfd.readouterr().out.splitlines() == [
        "return_after needs a Time of zero or more",
        "maxwait needs a Time of zero or more",
    ]


def test_a_spawned_coroutine_cannot_use_the_ports_of_the_node_or_the_functions_of_raio(capfd):
    class Sender(Node):
        out = OutputPort[int]()

        async def set_output(self):
            self.out.set(1)

        async def read_clock(self):
            return raio.now()

        @task
        async def main(self):
            for coroutine in [self.set_output(), self.read_clock()]:
                try:
                    await raio.spawn(coroutine)
                except RuntimeError as error:
                    print(error)

    raio.run(Sender())
    refusal = "no raio node is running on this thread"
    assert capfd.readouterr().out.splitlines() == [refusal, refusal]


def test_a_spawned_coroutine_can_send_to_an_action_of_the_node(capfd):
    class Listener(Node):
        readings = Action[int]()

        async def read_sensor(self):
            self.readings.send(5)

        @task
        async def main(self):
            await raio.spawn(self.read_sensor())
            print("reading", await self.readings)

    raio.run(Listener())
    assert capfd.readouterr().out.splitlines() == ["reading 5"]


async def fail():
    await asyncio.sleep(0)
    raise ValueError("broken")


def test_an_error_in_a_spawned_coroutine_is_raised_in_the_tasks_that_await_its_task(capfd):
    class Catcher(Node):
        async def catch(self, name, failing):
            try:
                await failing
            except ValueError as error:
                print(name, "caught", error, "at", raio.now())

        async def fail_at_1ms(self):
            await raio.wait(1 * MS)
            raise ValueError("broken")

        @task
        async def main(self):
            failing = raio.spawn(fail())
            await raio.gather(self.catch("first", failing), self.catch("second", failing))
            await self.catch("later", failing)
            await self.catch("internal", raio.spawn_internal(self.fail_at_1ms()))

    raio.run(Catcher())
    assert capfd.readouterr().out.splitlines() == [
        "first caught broken at 0ns",
        "second caught broken at 0ns",
        "later caught broken at 0ns",
        "internal caught broken at 1ms",
    ]


class Twice(Node):
    """One task awaits one `Task` twice at a time, and gives up one of the two waits at 50ms."""

    def __init__(self, fails: bool, gives_up_first: bool):
        self.fails, self.gives_up_first = fails, gives_up_first

    async def work(self):
        await raio.wait(100 * MS)
        if self.fails:
            raise ValueError("broken")
        return "done"

    async def give_up(self, working):
        try:
            await raio.timeout(50 * MS, working)
        except TimeoutError:
            print("gave up at", raio.now())

    async def keep(self, working):
        try:
            print("kept", await working, "at", raio.now())
        except ValueError as error:
            print("caught", error, "at", raio.now())

    @task
    async def main(self):
        working = raio.spawn_internal(self.work())
        waits = [self.give_up(working), self.keep(working)]
        await raio.gather(*(waits if self.gives_up_first else reversed(waits)))


@pytest.mark.parametrize("gives_up_first", [True, False])
def test_a_task_that_gives_up_one_of_its_two_waits_for_a_task_still_gets_the_result(
    capfd, gives_up_first
):
    raio.run(Twice(fails=False, gives_up_first=gives_up_first))
    assert capfd.readouterr().out.splitlines() == ["gave up at 50ms", "kept done at 100ms"]


@pytest.mark.parametrize("gives_up_first", [True, False])
def test_a_task_that_gives_up_one_of_its_two_waits_for_a_task_still_gets_the_error(
    capfd, gives_up_first
):
    raio.run(Twice(fails=True, gives_up_first=gives_up_first))
    assert capfd.readouterr().out.splitlines() == ["gave up at 50ms", "caught broken at 100ms"]


def test_a_node_whose_tasks_have_ended_runs_on_until_its_spawned_coroutines_have_ended(capfd):
    async def tell_later():
        await asyncio.sleep(0.2)
        print("coroutine ended")

    async def body():
        raio.spawn(tell_later(), physical=True)  # No task awaits the result.
        print("task ended")

    run_task(body)
    assert capfd.readouterr().out.splitlines() == ["task ended", "coroutine ended"]


def test_an_error_in_a_spawned_coroutine_that_no_task_awaits_fails_the_node(capfd):
    async def body():
        raio.spawn(fail())
        await raio.wait(1 * S)
        print("never printed")

    with pytest.raises(RuntimeError, match=r"node 1 \(Worker\) exited with status 1"):
        run_task(body)
    captured = capfd.readouterr()
    assert "ValueError: broken" in captured.err and "never printed" not in captured.out


def test_an_error_in_a_task_that_gave_up_awaiting_it_fails_the_node(capfd):
    class Impatient(Node):
        async def fail_at_2ms(self):
            await raio.wait(2 * MS)
            raise ValueError("broken")

        @task
        async def main(self):
            try:
                await raio.timeout(1 * MS, raio.spawn_internal(self.fail_at_2ms()))
            except TimeoutError:
                print("gave up at", raio.now())
            await raio.wait(1 * S)
            print("never printed")

    with pytest.raises(RuntimeError, match=r"node 1 \(Impatient\) exited with status 1"):
        raio.run(Impatient())
    captured = capfd.readouterr()
    assert captured.out.splitlines() == ["gave up at 1ms"]
    assert "ValueError: broken" in captured.err


async def sleep_until_cancelled(started: threading.Event):
    started.set()
    try:
        await asyncio.sleep(3600)
    finally:
        print("finally ran")


async def compute_without_end(started: threading.Event):
    """Has no `await` at which it can be cancelled."""
    started.set()
    while True:
        sum(range(1000))


class Stopping(Node):
    """Ends at 1ms, by a shutdown or by a failure, while a coroutine that it spawned still runs."""

    def __init__(self, coroutine_function, fails: bool):
        self.coroutine_function, self.fails = coroutine_function, fails

    @task
    async def main(self):
        atexit.register(print, "exit handler ran")
        started = threading.Event()
        raio.spawn(self.coroutine_function(started), physical=True)
        started.wait()
        await raio.wait(1 * MS)
        if self.fails:
            raise ValueError("broken")
        raio.request_shutdown()

    def shutdown(self):
        print("shut down at", raio.now())


def test_a_node_that_shuts_down_cancels_a_spawned_coroutine_that_still_runs(capfd):
    raio.run(Stopping(sleep_until_cancelled, fails=False))
    printed = capfd.readouterr().out.splitlines()
    assert printed == ["shut down at (1ms, 1)", "finally ran", "exit handler ran"]


def test_a_node_that_fails_cancels_a_spawned_coroutine_that_still_runs(capfd):
    with pytest.raises(RuntimeError, match=r"node 1 \(Stopping\) exited with status 1"):
        raio.run(Stopping(sleep_until_cancelled, fails=True))
    captured = capfd.readouterr()
    assert captured.out.splitlines() == ["finally ran", "exit handler ran"]
    assert "ValueError: broken" in captured.err


def test_a_spawned_coroutine_that_has_yet_to_start_does_not_start_once_the_node_has_ended(capfd):
    async def sleep_until_cancelled(started: threading.Event):
        # One write for each line, so that the lines of two threads do not mix.
        sys.stdout.write("started\n")
        started.set()
        try:
            await asyncio.sleep(3600)
        finally:
            sys.stdout.write("finally ran\n")

    spawned_count = 4 * os.cpu_count()  # More than the process has worker threads.

    async def body():
        started = threading.Event()
        for _ in range(spawned_count):
            raio.spawn(sleep_until_cancelled(started), physical=True)
        started.wait()
        raio.request_shutdown()

    run_task(body)
    printed = capfd.readouterr().out.splitlines()
    started_count = printed.count("started")
    assert 0 < started_count < spawned_count
    assert sorted(printed) == ["finally ran"] * started_count + ["started"] * started_count


def test_a_coroutine_that_cannot_be_cancelled_ends_with_the_process_of_a_node_that_shuts_down(
    capfd,
):
    raio.run(Stopping(compute_without_end, fails=False))
    # The process ends without the interpreter's shutdown, so the exit handler does not run.
    assert capfd.readouterr().out.splitlines() == ["shut down at (1ms, 1)"]


def test_a_coroutine_that_cannot_be_cancelled_ends_with_the_process_of_a_node_that_fails(capfd):
    with pytest.raises(RuntimeError, match=r"node 1 \(Stopping\) exited with status 1"):
        raio.run(Stopping(compute_without_end, fails=True))
    captured = capfd.readouterr()
    assert captured.out == "" and "ValueError: broken" in captured.err


def test_a_node_that_exits_keeps_its_exit_status_while_a_coroutine_cannot_be_cancelled():
    async def body():
        started = threading.Event()
        raio.spawn(compute_without_end(started), physical=True)
        started.wait()
        sys.exit(3)

    with pytest.raises(RuntimeError, match=r"node 1 \(Worker\) exited with status 3"):
        run_task(body)


def test_an_exit_with_a_message_prints_only_the_message_while_a_coroutine_cannot_be_cancelled(
    capfd,
):
    async def body():
        started = threading.Event()
        raio.spawn(compute_without_end(started), physical=True)
        started.wait()
        sys.exit("a message")

    with pytest.raises(RuntimeError, match=r"node 1 \(Worker\) exited with status 1"):
        run_task(body)
    assert capfd.readouterr().err == "a message\n"


def test_a_result_that_arrives_after_the_node_has_shut_down_is_not_handled(capfd):
    class Stopped(Node):
        @task
        async def main(self):
            self.release = threading.Event()
            added = raio.spawn(add_once_released(self.release, 1, 2), maxwait=Time.ZERO)
            raio.request_shutdown_after(1 * MS)
            print("sum", await added, "at", raio.now())

        def shutdown(self):
            print("shut down at", raio.now())
            self.release.set()
            time.sleep(0.5)  # The result arrives while the node's process still runs.

    raio.run(Stopped())
    assert capfd.readouterr().out.splitlines() == ["shut down at 1ms"]


WAITING = """
import asyncio

import raio
from raio import Node, task


async def sleep_until_cancelled():
    print("started")
    try:
        await asyncio.sleep(3600)
    finally:
        print("finally ran")


async def compute_without_end():
    print("started")
    while True:
        sum(range(1000))


class Waiting(Node):
    @task
    async def main(self):
        await raio.spawn(COROUTINE_FUNCTION())

    def shutdown(self):
        print("shutting down")


raio.run(Waiting())
"""


def interrupt_waiting_node(tmp_path, coroutine_function: str) -> str:
    """Send ^C to an app whose node waits without limit for the result of a coroutine that runs.

    Return what the app printed after that.
    """
    script = tmp_path / "waiting.py"
    script.write_text(WAITING.replace("COROUTINE_FUNCTION", coroutine_function))
    pipe = subprocess.PIPE
    command = [sys.executable, str(script)]
    # The app gets a process group of its own, as it has in a terminal.
    app = subprocess.Popen(command, stdout=pipe, stderr=pipe, text=True, start_new_session=True)
    assert app.stdout.readline() == "started\n"
    os.killpg(app.pid, signal.SIGINT)
    printed, errors = app.communicate(timeout=30)
    assert errors.rstrip().endswith("KeyboardInterrupt")
    assert app.returncode == -signal.SIGINT
    return printed


def test_ctrl_c_ends_a_node_that_waits_without_limit_for_a_result(tmp_path):
    assert interrupt_waiting_node(tmp_path, "compute_without_end") == "shutting down\n"


def test_ctrl_c_cancels_a_spawned_coroutine_that_still_runs(tmp_path):
    printed = interrupt_waiting_node(tmp_path, "sleep_until_cancelled")
    assert printed == "shutting down\nfinally ran\n"
