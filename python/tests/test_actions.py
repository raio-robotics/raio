import threading

import pytest
import raio
from raio import MS, Action, InputPort, Node, OutputPort, reaction, task
from nodes import Ticker, lines


class Feeder(Node):
    numbers = Action[int]()

    @task
    async def main(self):
        threading.Thread(target=self.feed).start()
        last = raio.now()
        async for number in self.numbers:
            later, last = self.numbers.timestamp > last, self.numbers.timestamp
            print(number, self.numbers.timestamp == raio.now(), later)
        print("closed", self.numbers.closed)

    def feed(self):
        for number in range(3):
            self.numbers.send(number)
        self.numbers.close()


def test_values_sent_from_a_thread_arrive_in_order_as_physical_events(capfd):
    raio.run(Feeder())
    assert capfd.readouterr().out.splitlines() == [
        "0 True True",  # Each value has the timestamp of its arrival, after the one before it.
        "1 True True",
        "2 True True",
        "closed True",
    ]


class Waker(Node):
    wake = Action[str]()

    @task
    async def main(self):
        await raio.wait(1 * MS)
        self.wake.send("first")
        self.wake.send("second")
        print(await self.wake, await self.wake, raio.now() > 1 * MS)
        self.wake.close()
        self.wake.close()  # Closing again changes nothing.
        try:
            self.wake.send("late")
        except RuntimeError as error:
            print(error)
        async for _ in self.wake:
            print("never printed")
        print("closed", self.wake.closed)


def test_a_task_can_send_to_an_action_of_its_own_node_until_it_closes_it(capfd):
    raio.run(Waker())
    assert capfd.readouterr().out.splitlines() == [
        "first second True",
        "Waker.wake is closed",
        "closed True",
    ]


class Reactor(Node):
    wake = Action[int]()

    @task
    async def main(self):
        self.wake.send(1)
        self.wake.send(2)
        self.wake.close()

    @reaction(wake)
    def show(self):
        print(self.wake.value, self.wake.timestamp == raio.now())


def test_an_action_triggers_a_reaction(capfd):
    raio.run(Reactor())
    assert capfd.readouterr().out.splitlines() == ["1 True", "2 True"]


class Forwarder(Node):
    wake = Action[int]()
    out = OutputPort[int]()

    @task
    async def main(self):
        self.wake.send(7)
        self.wake.close()

    @reaction(wake)
    def forward(self):
        self.out.set(self.wake.value)
        print(f"sent at {raio.now()}")


class Listener(Node):
    inp = InputPort[int]()

    @reaction(inp)
    def show(self):
        # The delay of the connection is 10ms.
        print(f"sent at {self.inp.timestamp - 10 * MS}")
        print("received", self.inp.value, self.inp.timestamp == raio.now())


def test_a_value_sent_at_the_timestamp_of_an_action_has_that_timestamp_plus_the_delay(capfd):
    forwarder, listener = Forwarder(), Listener()
    raio.connect(forwarder.out, listener.inp, delay=10 * MS)
    raio.run(forwarder, listener)
    received, sent_by_forwarder, sent_for_listener = lines(capfd)
    assert sent_by_forwarder == sent_for_listener
    assert received == "received 7 True"


def test_an_action_takes_no_connection():
    with pytest.raises(ValueError, match="connect needs an input port of a node instance"):
        raio.connect(Ticker(1 * MS, 1).out, Waker().wake)
