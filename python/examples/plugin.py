"""A plugin that counts the bytes that arrive on each input port of its node."""

import raio
from raio import MS, InputPort, Node, OutputPort, Plugin, reaction, task


class ByteCounter(Plugin):
    def on_start(self, node):
        self.port_names = [port.name for port in node.ports]
        self.byte_counts = [0] * len(node.ports)  # the bytes that arrived on each port

    def on_input(self, port, timestamp, value_timestamp, value):
        self.byte_counts[port] += len(value)

    def on_end(self):
        for name, byte_count in zip(self.port_names, self.byte_counts):
            print(f"{name} got {byte_count} bytes")


class Producer(Node):
    out = OutputPort[str]()

    @task
    async def produce(self):
        for greeting in ("hello", "hello world"):
            await raio.wait(1 * MS)
            self.out.set(greeting)


class Sink(Node):
    inp = InputPort[str]()

    @reaction(inp)
    def show(self):
        print(f"sink received {self.inp.value!r}")


producer, sink = Producer(), Sink()
raio.connect(producer.out, sink.inp)
sink.plugin(ByteCounter())
raio.run(producer, sink)
