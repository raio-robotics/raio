---
sidebar_position: 5
---

# Plugins

A **plugin** is an object that a node calls at the places where an event enters it: a value on a port, the result of spawned work, a closing, a shutdown. Each such place is a **hook**. A plugin observes the events, or supplies them in place of the node's connections, threads and spawned work. One more hook tells a plugin each timestamp that the node moves to.

Raio knows nothing of what a plugin does. A plugin is a package of its own that depends on Raio, and Raio calls it only through the interface on this page, which it has in Rust and in Python. Two plugins are built this way. In [`raio_record`](../tutorial/recording.md), in `record`, a `Recorder` observes each event and a `Replayer` supplies each event. In [`raio_telemetry`](../tutorial/telemetry.md), in `telemetry`, a `Telemetry` sends the lag of the node at each timestamp to the Rerun viewer.

## Writing a Plugin

A plugin implements the hooks that it uses, as methods with the same names in both languages. The plugin below counts the bytes that arrive on each input port of its node, and prints the counts when the node has ended. `node.plugin` adds it to the sink before the app runs.

![Diagram of plugin.py](img/plugin.svg)

In Rust, a plugin implements the trait `raio::plugin::Plugin`:

```rust title="core/examples/plugin.rs" {14-29,81}
//! A plugin that counts the bytes that arrive on each input port of its node.

use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::plugin::{Plugin, PluginNode};
use raio::time::{MS, Time};

#[derive(Default)]
struct ByteCounter {
    port_names: Vec<String>,
    /// The number of bytes that arrived on each port.
    byte_counts: Vec<usize>,
}

impl Plugin for ByteCounter {
    fn on_start(&mut self, node: &mut PluginNode) {
        self.port_names = node.ports.iter().map(|port| port.name.clone()).collect();
        self.byte_counts = vec![0; node.ports.len()];
    }

    fn on_input(&mut self, port: usize, _timestamp: Time, _value_timestamp: Time, value: &[u8]) {
        self.byte_counts[port] += value.len();
    }

    fn on_end(&mut self) {
        for (name, byte_count) in self.port_names.iter().zip(&self.byte_counts) {
            println!("{name} got {byte_count} bytes");
        }
    }
}

#[derive(Ports)]
struct Producer {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Producer {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn start(&self) {
        for greeting in ["hello", "hello world"] {
            self.node.wait(1 * MS).await;
            self.out.set(greeting.to_string());
        }
    }
}

#[derive(Ports)]
struct Sink {
    input: InputPort<String>,
}

#[node]
impl Sink {
    fn new(builder: &mut Builder) -> Self {
        Self {
            input: builder.input(),
        }
    }

    #[task]
    async fn start(&self) {
        while let Some((value, _)) = self.input.wait().await {
            println!("sink received {:?}", *value);
        }
    }
}

fn main() {
    let mut app = App::new();
    let producer = app.create_node(Producer::new);
    let sink = app.create_node(Sink::new);
    app.connect(&producer.out, &sink.input);
    sink.plugin(ByteCounter::default());
    app.run();
}
```

```console
$ cargo run --example plugin
sink received "hello"
sink received "hello world"
input got 18 bytes
```

In Python, a plugin is a subclass of `raio.Plugin`:

```python title="python/examples/plugin.py" {7-17,40}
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
```

```console
$ python python/examples/plugin.py
sink received 'hello'
sink received 'hello world'
inp got 46 bytes
```

The two counts differ because Rust nodes send a string with bincode and Python nodes with pickle.

A node calls the hook of an event when the event arrives, before a task handles it. The hook gets the timestamp at which the node handles the event, which can still lie ahead: a value that was sent for a later timestamp waits in the node until then.

The hooks run on the thread of the node, between its tasks, so a hook needs no lock and a slow hook delays the node. A hook stops its node with a panic in Rust and by raising an error in Python, and the node then fails as it does when a task fails.

A node calls its plugins in the order in which they were added. A node without a plugin takes the same path as it did before plugins existed: it calls no hook, and it does not serialize the values of its actions or the results of its spawned work.

In Python, a plugin travels to the process of its node with the node, so it has to be picklable when the app starts, as a node is. What cannot be pickled, such as an open file, is created in `on_start`, which runs in the node's process. A [`RustNode`](../tutorial/rust-and-python.md) takes its plugins in its own program.

## The Hooks

| Method | Called when | What the plugin gets |
|---|---|---|
| `on_start(node)` | The node starts. It has its ports and is not yet connected. | A `PluginNode`: what identifies the node, and `node.ports`, a `PluginPort` for each port and action, with its `name`, its `kind` and its `serializers`. |
| `on_input(port, timestamp, value_timestamp, value)` | A value arrives on an input port. | The timestamp at which the value is queued, the timestamp that it was sent for, and the bytes that the connection carried. |
| `on_action(port, timestamp, value)` | A value arrives on an action. | The timestamp of the value, and the value as bytes. |
| `on_close(port, timestamp)` | The closing of an input port or of an action arrives. | The timestamp at which the port closes. |
| `on_advance(timestamp, wall_clock)` | The node moves to a timestamp. | The timestamp, and the time of the node's wall clock at that moment. |
| `on_foreign_wake(task, timestamp)` | A future of another runtime wakes a task. Rust only. | The task, and the timestamp at which it resumes. |
| `on_result(spawn, timestamp, value)` | The result of a spawned future or coroutine arrives. | The number of the spawn, the timestamp at which the result is queued, and the result as bytes. |
| `on_shutdown(timestamp)` | The node shuts down with its app, or on an interrupt. | The timestamp of the shutdown. |
| `on_end()` | The run of the node has ended. | |

A `port` is the position of a port among the ports and actions of the node, in the order in which the node declares them. `node.ports` lists them in that order. The `kind` of a `PluginPort` is a `PortKind` in Rust, and `"input"`, `"output"` or `"action"` in Python. Its `serializers` are the names of the serializers of the port: one for an input and for an action, and one for each connection of an output. A timestamp is a `Time`.

A late value has a `value_timestamp` earlier than its `timestamp`. A late value that still waits moves one microstep on when another value takes its timestamp, so the node can handle it one microstep or more after the `timestamp` of the hook.

The value of an action and a result are serialized for the plugins: in Rust with the default serializer of the type, which is bincode unless the type implements `Payload` itself, and in Python with pickle. A result in Python is the pickle of a pair: `True` and what the coroutine returned, or `False` and the error that it raised.

`spawn` counts the calls of `node.spawn` or `raio.spawn` from zero, in the order of the calls.

The closing of a port is an event with a timestamp from the wall clock, as a value of an action is: the time of the node's wall clock, or one microstep after the last value that still waits on the port, if that is later. At that timestamp the tasks that wait for the port resume, and the port is closed for a task that reads it without waiting.

An interrupted node shuts down at the time of its wall clock, or at the timestamp of its next event if that is earlier. It therefore never goes past an event without handling it, and it handles no event at the timestamp of `on_shutdown` or later. `on_shutdown` is not called for a node that finished on its own before its app shut down. A node that has finished or shut down has no further event and calls no hook but `on_end`: a port that closes after that is not an event of the node.

`on_foreign_wake` is a hook of the Rust interface only. A task of a Python node awaits only Raio's own awaitables, so no future of another runtime wakes it.

## The Node at Its Start

The `PluginNode` of `on_start` has these fields beside `ports`:

| Field | What it holds |
|---|---|
| `name` | The name of the node, as a [diagram](../tutorial/diagram.md) shows it: the name of the type in Rust and of the class in Python. |
| `node_id` | The number of the node in its app, as a diagram shows it. |
| `coordinator_endpoint` | The address of the coordinator of the app, as in `127.0.0.1:41753`. Every node of one run has the same, also a Rust node in a Python app, and two apps that run at the same time on one machine have different ones. |
| `is_fast_forward` | Whether the node runs in fast-forward mode. In Rust the mode is that of the node, and in Python that of the app. |

`Telemetry` names the line of its node with `name` and `node_id`. The coordinator and the connections carry nothing for a plugin, so `coordinator_endpoint` is what the processes of one run have in common: `Telemetry` names the recording in the viewer with it, and the nodes of the run appear together. The system picks the port of the coordinator anew for each run, and a run that gets the port of an earlier run that the viewer still has continues the recording of that run: the viewer then draws both runs in one plot.

## The Advance Hook

A node calls `on_advance` each time it moves to a later timestamp, before it handles the events of that timestamp. The last call is for the timestamp at which the node shuts down, before `on_shutdown`. A node starts at the timestamp zero and does not move to it, so zero has no call.

`wall_clock - timestamp` is the [lag](../concepts/time.md#lag) of the node at the timestamp. In fast-forward mode the timestamp can be ahead of the wall clock.

A plugin gets this hook by implementing it, as it gets every other hook. A node with a plugin reads its wall clock once for each timestamp that it moves to, also when none of its plugins implements the hook: this took a node 80 nanoseconds at a timestamp in a measurement. A node without a plugin does not read it.

In Python, the call of an empty `on_advance` took a node another 180 nanoseconds, so the binding calls only a plugin whose class overrides `on_advance`. A `Recorder` does not, and a `Telemetry` does: also in fast-forward mode and when no viewer answers, where its `on_advance` does nothing.

The `on_advance` of a `Telemetry` leaves the timestamp and the wall clock to a thread of the plugin, which sends what it has to the viewer every 20 milliseconds. In a measurement, this took a node 0.7 microseconds at each timestamp in Python and 0.2 microseconds in Rust. At most 4096 values wait for the thread. A value that finds as many waiting is dropped, so a node that measures faster than the thread sends has gaps in its line.

A viewer that still runs but takes no values, such as one that hangs, does not make the node wait. The values first wait in the memory of the node's process, up to a limit, and are dropped from then on. In a measurement at 100 values a second, the process grew by 16 MiB a minute for 12 minutes, by 187 MiB in all, and then stopped growing.

## Supplying Events

A plugin that calls **`node.supply_events(events)`** in `on_start` supplies every event of the node. The node then uses no connection into it and drops what its senders send, discards what its threads send to its actions, and does not run its spawned futures or coroutines. It never waits for a sender or for a result.

Below, a plugin supplies one value and the closing of the sink's input. The diagram is the one above.

In Rust, an event is a variant of `raio::plugin::Event`, which has the fields of the hook of the same name:

```rust title="src/main.rs" {12-23}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::plugin::{Event, Plugin, PluginNode};
use raio::serializer::Serializer;
use raio::serializer::bincode::BincodeSerializer;
use raio::time::MS;

struct Greeter;

impl Plugin for Greeter {
    fn on_start(&mut self, node: &mut PluginNode) {
        let greeting = "hello from a plugin".to_string();
        node.supply_events(vec![
            Event::Input {
                port: 0,
                timestamp: 5 * MS,
                value_timestamp: 5 * MS,
                value: BincodeSerializer.serialize(&greeting),
            },
            Event::Close {
                port: 0,
                timestamp: 6 * MS,
            },
        ]);
    }
}

#[derive(Ports)]
struct Producer {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Producer {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn start(&self) {
        self.node.wait(1 * MS).await;
        self.out.set("hello world".to_string());
    }
}

#[derive(Ports)]
struct Sink {
    input: InputPort<String>,
}

#[node]
impl Sink {
    fn new(builder: &mut Builder) -> Self {
        Self {
            input: builder.input(),
        }
    }

    #[task]
    async fn start(&self) {
        while let Some((value, timestamp)) = self.input.wait().await {
            println!("sink received {:?} at {timestamp}", *value);
        }
    }
}

fn main() {
    let mut app = App::new();
    let producer = app.create_node(Producer::new);
    let sink = app.create_node(Sink::new);
    app.connect(&producer.out, &sink.input);
    sink.plugin(Greeter);
    app.run();
}
```

```console
$ cargo run
sink received "hello from a plugin" at 5ms
```

In Python, an event is a tuple of the name of its hook and the arguments of that hook:

```python title="supply.py" {8-11}
import pickle
import raio
from raio import MS, InputPort, Node, OutputPort, Plugin, reaction, task

class Greeter(Plugin):
    def on_start(self, node):
        greeting = pickle.dumps("hello from a plugin")
        node.supply_events([
            ("on_input", 0, 5 * MS, 5 * MS, greeting),
            ("on_close", 0, 6 * MS),
        ])

class Producer(Node):
    out = OutputPort[str]()

    @task
    async def produce(self):
        await raio.wait(1 * MS)
        self.out.set("hello world")

class Sink(Node):
    inp = InputPort[str]()

    @reaction(inp)
    def show(self):
        print(f"sink received {self.inp.value!r} at {raio.now()}")

producer, sink = Producer(), Sink()
raio.connect(producer.out, sink.inp)
sink.plugin(Greeter())
raio.run(producer, sink)
```

```console
$ python supply.py
sink received 'hello from a plugin' at 5ms
```

The sink gets the value of the plugin and not the `hello world` of the producer.

The events are `on_input`, `on_action`, `on_close`, `on_result` and `on_shutdown`, in the order in which the node gets them. The node handles each at its timestamp, which never comes from the wall clock. A value of an input is deserialized with the serializer of the input, and a value of an action or a result as the hook above describes it. A supplied result goes to the spawn of its number, and a spawn without one never gets a result.

A node with a supplied shutdown asks its app when it starts to shut down at the supplied timestamp, and offers that timestamp whatever the coordinator asks. The app is therefore in a shutdown from its start: a request of another node changes nothing, and a node whose tasks end keeps its outputs open until the shutdown. The node shuts down at the supplied timestamp, whatever the coordinator names. The other nodes shut down at the latest timestamp that any node offers, which is the supplied one unless a node is already at or past it when it is asked. An interrupt still stops the node at once.

Every supplied event arrives when the node starts: every plugin of the node then gets each event through its hooks, in the order of the events, each with the timestamp at which the node handles it later. A recorder beside a replayer therefore writes the replayed events again. All supplied events are in memory from the start of the node to its end.

A node takes one plugin that supplies events. A second call of `supply_events` stops the node at its start, with a message that names both plugins: in Rust by what `Plugin::name` returns, which is the name of the type unless the plugin overrides it, and in Python by the `repr` of the plugin.

## A Rust Plugin in a Python App

In a Python app, Raio calls every plugin through the Python interface. A plugin written in Rust therefore has a Python package whose class is a `raio.Plugin` and calls the plugin's Rust code. `raio_record` and `raio_telemetry` have these parts:

| Directory | Package | What it holds |
|---|---|---|
| `record` | The crate `raio-record-rs` | `Recorder` and `Replayer` as implementations of `Plugin`, and the reading and writing of the file. |
| `record/python` | The Python package `raio-record-py` | The extension module `raio_record._rs`, which gives Python the reading and writing of the file, and the classes `Recorder` and `Replayer`, which are subclasses of `raio.Plugin`. |
| `telemetry` | The crate `raio-telemetry-rs` | `Telemetry` as an implementation of `Plugin`, and `LagLine`, the line of one node in the viewer. |
| `telemetry/python` | The Python package `raio-telemetry-py` | The extension module `raio_telemetry._rs`, which gives Python `LagLine`, and the class `Telemetry`, which is a subclass of `raio.Plugin`. |

The extension module of such a package is not the extension module of Raio. The two are built separately, so they share no Rust statics and no thread-locals, and a Rust type of one is not a Rust type of the other. Everything between Raio and the plugin passes through Python objects: a timestamp is a `raio.Time`, which the plugin reads through `nanos` and `microstep` and makes with `raio.Time(nanos, microstep)`, a value is `bytes`, and a port is a `raio.PluginPort`, which is a named tuple.

## Where the Hooks Are

Each hook is called at one place in the core:

| Hook | Place |
|---|---|
| `on_start`, `on_end` | The `run` closure of `CreatedNode::with_starts` in `core/src/app/run.rs`, before the node connects and after `scheduler.run`. |
| `on_input` | `deliver` in `core/src/app/connection.rs`, where a frame becomes a queued value. |
| `on_action` | The task that `Builder::action` creates in `core/src/app/builder.rs`. |
| `on_close` | `InputChannel::close` in `core/src/app/port.rs`. |
| `on_advance` | `NodeScheduler::notify_advance` in `core/src/node/scheduler/timestamps.rs`, which `advance_to` calls there and `finish_at` calls in `core/src/node/scheduler/shutdown.rs`. |
| `on_foreign_wake` | `NodeScheduler::defer` in `core/src/node/scheduler/run.rs`. |
| `on_result` | The forwarding task of an `ExternalTask` in `core/src/app/external_task.rs`. |
| `on_shutdown` | `NodeScheduler::finish_at` in `core/src/node/scheduler/shutdown.rs`. |

`NodeScheduler::call_plugins` in `core/src/node/scheduler/mod.rs` calls a hook on every plugin, and calls none once the node has finished or shut down.

`start_plugins` in `core/src/app/supply.rs` calls `on_start`, and puts each supplied event where the node finds it at its timestamp: a value on the queue of its port, a closing on the channel of its port, a result with the scheduler until its spawn is called, and a shutdown as the shutdown timestamp of the node. `Link::run` in `core/src/coordinator/link.rs` asks the coordinator for the shutdown of the app at the supplied timestamp when a node with a supplied shutdown starts.

Every timestamp that comes from the wall clock is made by `NodeScheduler::mint_physical_timestamp`, and each of its callers is one of the places above. A node whose events a plugin supplies calls it only for an interrupt and for a future of another runtime, at which a `Replayer` stops the node.

In Python, `run_node` in `python/src/run.rs` adds each plugin of the node as a `PyPlugin`, which calls the method of the same name on the Python object for each hook.

## The Recording File

A recording of `raio_record` starts with the line `raio recording 1`, which names the format and its version. Records follow, each as its length in four bytes, lowest first, and its bincode encoding. The first record holds the ports of the node, as `on_start` gets them. Each further record is one event, in the order in which the node got them.

The recorder writes each record from the bytes that its hook gets, without a copy of the value, and gives the record to the operating system before the hook returns. The file therefore holds each event before the node handles it. A record is shorter than 4 GiB: a longer one stops the node, as a write that fails does.

The file has no end mark: a recording ends where the node ended or was killed. A node that is killed while it writes a record leaves a part of the record at the end of the file, and a replayer reads the file up to that record. A record that is whole and cannot be decoded stops the replayed node at its start, with a message. A change of the records changes the version in the first line, and a replayer refuses a file with another first line. `record/tests/replay/recording.rs` compares a recording with its bytes, so that a change of a type of the core cannot change the records unnoticed.

The recorder writes on the thread of the node, so a large value delays the node. In a measurement with 30 values a second, a node handled a value of 1 MiB about 1 ms after its timestamp in Python and about 0.6 ms after it in Rust, and a value of 4 MiB about 3 ms after it in both. Without a `Recorder` it handled both a few microseconds after their timestamps.

A replayer reads the whole file before the node starts, and holds it in memory until the node ends. In a measurement in Python, the replay of a recording of 240 MiB took 507 MiB of memory. In Rust, the replay of a recording of 256 MiB took 270 MiB of memory and started 0.8 s later.
