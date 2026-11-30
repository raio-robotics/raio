import asyncio
import threading

import pytest
import raio
from raio import MS, S, InputPort, Node, task
from nodes import Ticker


def feed(sink, *tickers):
    """Run a sink in fast-forward, fed by tickers on its inputs named a, b, ..."""
    for name, ticker in zip("ab", tickers):
        raio.connect(ticker.out, getattr(sink, name))
    raio.run(*tickers, sink, fast_forward=True)


class Gather(Node):
    a = InputPort[int]()
    b = InputPort[int]()

    @task
    async def main(self):
        first, second = await raio.gather(self.a, self.b)
        print(raio.now(), first, second)
        print(*await raio.gather(raio.wait(2 * S), self.pause(), raio.wait(1 * S)))
        print(await raio.gather())

    async def pause(self):
        await raio.wait(500 * MS)
        return await raio.wait(500 * MS)


def test_gather_returns_every_result_in_order_once_all_have_finished(capfd):
    feed(Gather(), Ticker(300 * MS, 1), Ticker(1 * S, 1))
    assert capfd.readouterr().out.splitlines() == ["1s 0 0", "3s 2s 2s", "()"]


class Failing(Node):
    @task
    async def main(self):
        try:
            await raio.gather(self.slow(), self.fail())
        except ValueError as error:
            print(f"caught {error} at {raio.now()}")

    async def slow(self):
        try:
            await raio.wait(1 * raio.HOUR)
        finally:
            print("slow is dropped")

    async def fail(self):
        await raio.wait(1 * MS)
        raise ValueError("broken")


def test_gather_raises_the_first_error_and_drops_the_others(capfd):
    raio.run(Failing(), fast_forward=True)
    assert capfd.readouterr().out.splitlines() == ["slow is dropped", "caught broken at 1ms"]


class Select(Node):
    a = InputPort[int]()
    b = InputPort[int]()

    @task
    async def main(self):
        print(await raio.select(self.a, self.b))
        print(await raio.select(self.a, self.b))
        ready = await raio.select(value=self.b, late=raio.wait(10 * S))
        print("value", ready["value"], raio.now())
        ready = await raio.select(value=self.b, late=raio.wait(250 * MS))
        print("late", ready["late"])
        async for _ in self.a:
            pass
        try:
            await raio.select(self.a, self.b)
        except raio.Closed as closed:
            print("closed:", closed)


def test_select_returns_what_finished_first_and_drops_the_others(capfd):
    feed(Select(), Ticker(500 * MS, 2), Ticker(1 * S, 3))
    assert capfd.readouterr().out.splitlines() == [
        "{0: 0}",
        "{0: 1, 1: 0}",  # Both inputs have a value at 1s.
        "value 1 2s",
        "late 2250ms",
        "closed: Select.a is closed",
    ]


class Timeouts(Node):
    a = InputPort[int]()

    @task
    async def main(self):
        try:
            await raio.timeout(250 * MS, self.a)
        except TimeoutError as expired:
            print(f"{expired} at {raio.now()}")
        try:
            await raio.timeout(500 * MS, self.slow())
        except TimeoutError:
            print(f"slow is dropped: {self.dropped} at {raio.now()}")
        print("value", await raio.timeout(10 * S, self.a), raio.now())
        print("wait", await raio.wait(700 * MS))

    async def slow(self):
        try:
            await raio.wait(1 * raio.HOUR)
        finally:
            self.dropped = True


def test_timeout_raises_once_the_duration_has_passed_and_drops_what_it_awaited(capfd):
    feed(Timeouts(), Ticker(1 * S, 1))
    assert capfd.readouterr().out.splitlines() == [
        "no result within 250ms at 250ms",
        "slow is dropped: True at 750ms",
        "value 0 1s",
        "wait 1700ms",
    ]


class Spawner(Node):
    a = InputPort[int]()

    @task
    async def main(self):
        doubled = raio.spawn_internal(self.double())
        print("spawned", doubled.done(), raio.now())
        print("joined", await doubled, doubled.done(), raio.now())
        print("again", await doubled)
        raio.spawn_internal(self.late())

    async def double(self):
        return 2 * (await self.a + 1)

    async def late(self):
        print("late", await raio.wait(1 * S))


def test_a_spawned_task_runs_on_its_own_and_gives_its_result_to_those_that_await_it(capfd):
    feed(Spawner(), Ticker(1 * S, 1))
    assert capfd.readouterr().out.splitlines() == [
        "spawned False 0ns",
        "joined 2 True 1s",
        "again 2",
        "late 2s",  # The node runs on until the task that it spawned last has finished.
    ]


def test_an_error_in_a_spawned_task_fails_the_app(capfd):
    class Faulty(Node):
        @task
        async def main(self):
            await raio.spawn_internal(self.fail())
            print("never printed")

        async def fail(self):
            await raio.wait(1 * MS)
            raise ValueError("broken")

    with pytest.raises(RuntimeError, match=r"node 1 \(Faulty\) exited with status 1"):
        raio.run(Faulty())
    captured = capfd.readouterr()
    assert "ValueError: broken" in captured.err and "never printed" not in captured.out


def test_a_combinator_takes_awaitables():
    with pytest.raises(TypeError, match="1 is not awaitable"):
        raio.gather(1)
    with pytest.raises(TypeError, match="1 is not awaitable"):
        raio.select(1)
    with pytest.raises(ValueError, match="select needs at least one awaitable"):
        raio.select()


class Threaded(Node):
    @task
    async def main(self):
        started = await raio.wait(1 * MS)
        thread = await raio.spawn(self.sleep())
        print(thread != threading.get_ident(), raio.is_physical(), raio.now() > started)

    @task
    async def tick(self):
        for _ in range(3):
            print("tick", await raio.wait(10 * MS))

    async def sleep(self):
        await asyncio.sleep(0.2)
        return threading.get_ident()


def test_spawn_runs_a_coroutine_on_a_worker_thread_and_gives_its_result_physically(capfd):
    raio.run(Threaded())
    # The ticks keep their logical timestamps while the worker thread runs the coroutine.
    assert capfd.readouterr().out.splitlines() == [
        "tick 10ms",
        "tick 20ms",
        "tick 30ms",
        "True True True",
    ]


class Logical(Node):
    @task
    async def main(self):
        started = await raio.wait(1 * MS)
        result = await raio.spawn(self.sleep(), logical=14 * MS)
        late = raio.physical_now() - started >= 100 * MS
        print(result, raio.now(), raio.is_physical(), late)
        try:
            await raio.spawn(self.fail(), logical=2 * MS)
        except ValueError as error:
            print("raised", error, raio.now())
        unused = self.sleep()
        try:
            raio.spawn(unused, logical=0 * MS)
        except ValueError as error:
            print(error)
        unused.close()

    @task
    async def tick(self):
        for _ in range(3):
            print("tick", await raio.wait(10 * MS), raio.physical_now() < 100 * MS)

    async def sleep(self):
        await asyncio.sleep(0.1)
        return "slept"

    async def fail(self):
        raise ValueError("broken")


def test_spawn_with_logical_gives_the_result_at_a_logical_timestamp_however_long_it_takes(capfd):
    raio.run(Logical())
    # The node runs the tick before the result's timestamp on time, and waits for the result.
    assert capfd.readouterr().out.splitlines() == [
        "tick 10ms True",
        "slept 15ms False True",
        "raised broken 17ms",
        "spawn needs a positive Time for logical, such as 20 * MS",
        "tick 20ms False",
        "tick 30ms False",
    ]


class Catcher(Node):
    @task
    async def main(self):
        for spawn in (raio.spawn, raio.spawn_internal):
            failing = spawn(self.fail())
            await raio.wait(1 * MS)
            for _ in range(2):
                try:
                    await failing
                except ValueError as error:
                    print(spawn.__name__, "raised", error)

    async def fail(self):
        raise ValueError("broken")


def test_an_error_in_a_spawned_task_is_raised_in_each_task_that_awaits_it(capfd):
    raio.run(Catcher())
    lines = ["spawn raised broken"] * 2 + ["spawn_internal raised broken"] * 2
    assert capfd.readouterr().out.splitlines() == lines


def test_an_error_in_a_spawned_task_that_no_task_can_await_fails_the_app(capfd):
    class Faulty(Node):
        @task
        async def main(self):
            raio.spawn(self.fail())
            await raio.wait(1 * S)
            print("never printed")

        async def fail(self):
            raise ValueError("broken")

    with pytest.raises(RuntimeError, match=r"node 1 \(Faulty\) exited with status 1"):
        raio.run(Faulty())
    captured = capfd.readouterr()
    assert "ValueError: broken" in captured.err and "never printed" not in captured.out


def test_an_error_that_no_task_awaited_before_the_node_ended_fails_the_app(capfd):
    class Faulty(Node):
        @task
        async def main(self):
            self.failing = raio.spawn(self.fail())
            await raio.wait(1 * MS)
            print("main ended")

        async def fail(self):
            raise ValueError("broken")

    with pytest.raises(RuntimeError, match=r"node 1 \(Faulty\) exited with status 1"):
        raio.run(Faulty())
    captured = capfd.readouterr()
    assert "ValueError: broken" in captured.err and "main ended" in captured.out
