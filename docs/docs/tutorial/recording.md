---
sidebar_position: 12
---

# Recording and Replay

<LanguageSelector />

A node behaves the same whenever it gets the same events at the same timestamps. A **`Recorder`** writes the events of a node to a file. A **`Replayer`** runs the node again on the events of that file, without the sensors, servers and threads that fed it.

Both are **plugins**: objects that a node calls where an event enters it. They are in a package of their own, `raio_record`, which is not yet on PyPI and crates.io. Until it is, Raio and `raio_record` are installed together from the repository.

<Python>

```bash
git clone https://github.com/raio-robotics/raio
pip install ./raio/python ./raio/record/python
```

pip builds both packages from source, which needs the [Rust toolchain](https://rustup.rs).

</Python>
<Rust>

```toml title="Cargo.toml"
[dependencies]
raio-rs = { git = "https://github.com/raio-robotics/raio" }
raio-record-rs = { git = "https://github.com/raio-robotics/raio" }
```

</Rust>

## Recording a Node

<Python>

**`node.plugin(Recorder(path))`** records a node to the file at `path`. It is called before `raio.run`, and each node has a file of its own.

Below, `Sensor` sends three samples, each with the wall clock at its arrival as its timestamp. With the argument `record`, the program records `Monitor`.

</Python>
<Rust>

**`node.plugin(Recorder::new(path))`** records a node to the file at `path`. `node` is what `app.create_node` returns. The call comes before `app.run`, and each node has a file of its own.

Below, `Sensor` sends three samples, each with the wall clock at its arrival as its timestamp. With the argument `record`, the program records `Monitor`.

</Rust>

![Diagram of record.py](img/record.svg)

<Python>

```python title="record.py" {36,38}
import sys
import threading
import time
import raio
from raio import Action, InputPort, Node, OutputPort, task
from raio_record import Recorder, Replayer

class Sensor(Node):
    samples = Action[int]()
    out = OutputPort[int]()

    @task
    async def forward(self):
        threading.Thread(target=self.sample, daemon=True).start()
        async for sample in self.samples:
            self.out.set(sample)

    def sample(self):
        for sample in (1, 2, 3):
            time.sleep(0.01)
            self.samples.send(sample)
        self.samples.close()

class Monitor(Node):
    inp = InputPort[int]()

    @task
    async def show(self):
        async for sample in self.inp:
            print(f"sample {sample} at {raio.now()}")
        print(f"the sensor stopped at {raio.now()}")

sensor, monitor = Sensor(), Monitor()
raio.connect(sensor.out, monitor.inp)
if sys.argv[1] == "record":
    monitor.plugin(Recorder("monitor.recording"))
else:
    monitor.plugin(Replayer("monitor.recording"))
raio.run(sensor, monitor)
```

</Python>
<Rust>

```rust title="src/main.rs" {66,68}
use raio::app::{Action, App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio_record::{Recorder, Replayer};
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Sensor {
    samples: Action<u32>,
    out: OutputPort<u32>,
}

#[node]
impl Sensor {
    fn new(builder: &mut Builder) -> Self {
        Self {
            samples: builder.action(),
            out: builder.output(),
        }
    }

    #[task]
    async fn forward(&self) {
        let handle = self.samples.handle();
        thread::spawn(move || {
            for sample in 1..=3 {
                thread::sleep(Duration::from_millis(10));
                handle.send(sample);
            }
        });
        while let Some((sample, _)) = self.samples.wait().await {
            self.out.set(*sample);
        }
    }
}

#[derive(Ports)]
struct Monitor {
    node: Node,
    input: InputPort<u32>,
}

#[node]
impl Monitor {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            input: builder.input(),
        }
    }

    #[task]
    async fn show(&self) {
        while let Some((sample, timestamp)) = self.input.wait().await {
            println!("sample {} at {timestamp}", *sample);
        }
        println!("the sensor stopped at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    let sensor = app.create_node(Sensor::new);
    let monitor = app.create_node(Monitor::new);
    app.connect(&sensor.out, &monitor.input);
    if std::env::args().nth(1).as_deref() == Some("record") {
        monitor.plugin(Recorder::new("monitor.recording"));
    } else {
        monitor.plugin(Replayer::new("monitor.recording"));
    }
    app.run();
}
```

</Rust>

<Python>

```console
$ python record.py record
sample 1 at 10551634ns
sample 2 at 20617758ns
sample 3 at 30722464ns
the sensor stopped at 31020104ns
```

</Python>
<Rust>

```console
$ cargo run -- record
sample 1 at 10308827ns
sample 2 at 20363681ns
sample 3 at 30417758ns
the sensor stopped at 30541509ns
```

</Rust>

The timestamps come from the wall clock, so another run prints other timestamps. The closing of the input is an event too. Its timestamp is the time of the wall clock when it arrives, or one microstep after the last sample that still waits, if that is later, so `Monitor` handles it after every sample. The file `monitor.recording` now holds the three samples and the closing, each with the timestamp at which `Monitor` handled it. Recording again replaces the file.

The tasks of a recorded node see the same events as without a `Recorder`. The recorder writes each event to the file on the thread of the node, before the node handles the event, so a large value delays the node.

<Python>

In a measurement with 30 values a second, a node handled a value of 1 MiB about 1 ms after its timestamp and a value of 4 MiB about 3 ms after it. Without a `Recorder` it handled both a few microseconds after their timestamps.

</Python>
<Rust>

In a measurement with 30 values a second, a node handled a value of 1 MiB about 0.6 ms after its timestamp and a value of 4 MiB about 3 ms after it. Without a `Recorder` it handled both a few microseconds after their timestamps.

</Rust>

A write that fails, for example because the disk is full, stops the node.

Each event is in the file before the node handles it, so the recording of a node that is killed holds every event that the node handled. An event that the node was still writing when it was killed is not replayed. Such a recording holds no shutdown: its replay handles every event and then runs on, until its app shuts down or an [interrupt](shutdown.md#interrupt) stops it.

## Replaying a Node

<Python>

**`node.plugin(Replayer(path))`** replays the recording at `path` on a node. With the argument `replay`, the program above replays `Monitor`:

```console
$ python record.py replay
sample 1 at 10551634ns
sample 2 at 20617758ns
sample 3 at 30722464ns
the sensor stopped at 31020104ns
```

</Python>
<Rust>

**`node.plugin(Replayer::new(path))`** replays the recording at `path` on a node. With the argument `replay`, the program above replays `Monitor`:

```console
$ cargo run -- replay
sample 1 at 10308827ns
sample 2 at 20363681ns
sample 3 at 30417758ns
the sensor stopped at 30541509ns
```

</Rust>

`Monitor` prints what it printed in the recorded run, timestamps included, in every replay.

A replayed node gets every event from the recording, at its recorded timestamp. A connection into it is not used: `Sensor` runs again and sends three new samples, and `Monitor` drops them. The rest of the app is unchanged, so an app replays one node with one added line. The connections out of a replayed node work as usual, and its receivers get what it sends.

A replayed node never waits for a sender or for a result, because the recording holds everything that will arrive. It still waits for the wall clock to reach each timestamp. In [fast-forward mode](../concepts/time.md#fast-forward) it does not, and the replay runs as fast as it can.

<Rust>

A Rust node runs in fast-forward mode when the function that builds it calls `builder.execution_mode(ExecutionMode::FastForward)`. The mode is that of one node. A replayed node in fast-forward mode is not held back by the other nodes, and the app ends only when its nodes that wait for the wall clock have reached the timestamp of the shutdown.

</Rust>

A node that shut down with its app in the recorded run shuts down at the same timestamp in a replay. It asks the app that it runs in for this shutdown when it starts. The other nodes shut down at that timestamp too, or later if one of them is already at or past it, and a request of another node for a shutdown changes nothing. The outputs of the replayed node stay open until the shutdown, so a receiver that waits for the node gets every value that it sends. A receiver with a [maxwait](connections.md#maxwait) on the connection goes on without the node as in any app: it can reach the timestamp of the shutdown before the last values of the node arrive, and it then shuts down without them.

An interrupt is recorded as the shutdown that it causes: the replay of a node that was interrupted shuts down at the same timestamp, without an interrupt. An interrupted node shuts down at the time of its wall clock, or at the timestamp of its next event if that is earlier. The recording also holds the events that the node had not handled when it was interrupted, such as a value that arrived while the node waited for another sender. The replayed node gets each of them at the timestamp of the shutdown or later, so the replay, which waits for no sender, handles the events that the recorded node handled and no other. An interrupt of the replay itself still stops the node at once.

## What a Recording Holds

A recording holds the events that enter the node. Everything else is computed again in a replay.

| Recorded | Not recorded |
| --- | --- |
| Values of input ports | Values of output ports |
| Values of actions | `wait` in the node's own tasks |
| Results of spawned work | `physical_now` |
| The closing of an input or an action | The state of the node |
| The shutdown of the node | Randomness |

A node therefore replays faithfully only if its tasks depend on nothing but its events. A task that reads `physical_now`, a random number or a file gets a new value in a replay.

A [late value](connections.md#maxwait) is recorded with the timestamp at which the node handled it and the timestamp that it was sent for, and a replayed node gets it at the same two timestamps.

<Python>

An input or an action closes at the recorded timestamp too. The tasks that wait for it resume there, and `port.closed` is true from that timestamp on.

A replay reads the whole recording before the node starts, which delays the start of the app, and holds it in memory until the node ends. In a measurement, the replay of a recording of 240 MiB took 507 MiB of memory.

</Python>
<Rust>

An input or an action closes at the recorded timestamp too. The tasks that wait for it resume there, and `closed()` is true from that timestamp on.

A replay reads the whole recording before the node starts, which delays the start of the app, and holds it in memory until the node ends. In a measurement, the replay of a recording of 256 MiB took 270 MiB of memory and started 0.8 s later.

</Rust>

## Actions and Spawned Work

In a replay, the node takes the values of its [actions](actions.md) and the results of its [spawned work](worker-threads.md) from the recording. A value that a thread sends to an action is discarded.

<Python>

A spawned coroutine does not run: the task that awaits it gets the recorded result at the recorded timestamp. Below, `ask_server` stands for a request to a server, and its reply differs in every run.

</Python>
<Rust>

A spawned future does not run: the task that awaits it gets the recorded result at the recorded timestamp. Below, `ask_server` stands for a request to a server, and its reply differs in every run.

</Rust>

![Diagram of replay_spawn.py](img/replay_spawn.svg)

<Python>

```python title="replay_spawn.py" {17}
import asyncio
import os
import sys
import raio
from raio import Node, task
from raio_record import Recorder, Replayer

async def ask_server(attempt: int) -> int:
    print("asking the server")
    await asyncio.sleep(0.02)
    return os.getpid() % 100 + attempt

class Controller(Node):
    @task
    async def plan(self):
        for attempt in (1, 2):
            goal = await raio.spawn(ask_server(attempt), physical=True)
            print(f"goal {goal} at {raio.now()}")

controller = Controller()
if sys.argv[1] == "record":
    controller.plugin(Recorder("controller.recording"))
else:
    controller.plugin(Replayer("controller.recording"))
raio.run(controller)
```

</Python>
<Rust>

```rust title="src/main.rs" {28-29}
use raio::app::{App, Builder, Node, Ports, node};
use raio_record::{Recorder, Replayer};
use std::thread;
use std::time::Duration;

fn ask_server(attempt: u32) -> u32 {
    println!("asking the server");
    thread::sleep(Duration::from_millis(20));
    std::process::id() % 100 + attempt
}

#[derive(Ports)]
struct Controller {
    node: Node,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn plan(&self) {
        for attempt in 1..=2 {
            let asking = self.node.spawn(async move { ask_server(attempt) });
            let goal = asking.physical().await;
            println!("goal {goal} at {}", self.node.now());
        }
    }
}

fn main() {
    let mut app = App::new();
    let controller = app.create_node(Controller::new);
    if std::env::args().nth(1).as_deref() == Some("record") {
        controller.plugin(Recorder::new("controller.recording"));
    } else {
        controller.plugin(Replayer::new("controller.recording"));
    }
    app.run();
}
```

</Rust>

<Python>

```console
$ python replay_spawn.py record
asking the server
goal 23 at 21072007ns
asking the server
goal 24 at 41622206ns
$ python replay_spawn.py replay
goal 23 at 21072007ns
goal 24 at 41622206ns
```

</Python>
<Rust>

```console
$ cargo run -- record
asking the server
goal 53 at 20374586ns
asking the server
goal 54 at 40528402ns
$ cargo run -- replay
goal 53 at 20374586ns
goal 54 at 40528402ns
```

</Rust>

The replay asks no server, and `plan` gets the two goals of the recorded run at their timestamps.

<Python>

The values of an action and the results of coroutines are recorded with pickle. A result that cannot be pickled fails the node when it is recorded. An error that a coroutine raised is recorded too, and is raised again in the awaiting task in a replay, with its type and arguments and without the traceback of the worker thread.

A spawn that had no result in the recorded run, because the node ended first, has none in a replay: a task that awaits it waits without end.

</Python>
<Rust>

The value of an action and the result of a spawned future are `Payload` types, as the values of ports are. Every type that implements serde's `Serialize` and `Deserialize` is one, and is recorded with bincode. A type chooses another serializer by implementing `Payload` itself.

A panic of a future fails the node and is not recorded. A spawn that had no result in the recorded run, because of a panic or because the node ended first, has none in a replay: a task that awaits it waits without end.

</Rust>

## A Recording That Does Not Fit

A replay needs the node that was recorded: the same ports and actions in the same order, with the same serializers. The value of an input is recorded as the bytes that its connection carried, so a replayed input takes the serializer of the recorded connection.

<Python>

A recording that does not fit stops the node at its start, and the message names the first difference. This is the replay of `monitor.recording` after the connection got the serializer `raio.MessagePack()`:

```console
RuntimeError: the recording monitor.recording does not fit the node: port 0 is an input with the serializer pickle in the recording (`inp`), and an input with the serializer msgpack in this node (`inp`)
```

</Python>
<Rust>

A recording that does not fit stops the node at its start, and the message names the first difference. This is the replay of `monitor.recording` after the connection got the serializer `MessagePackSerializer`:

```console
the recording monitor.recording does not fit the node: port 0 is an input with the serializer bincode in the recording (`input`), and an input with the serializer msgpack in this node (`input`)
```

</Rust>

The check cannot see a change of the type of a value under the same serializer, or a change of the node's code.

A node takes one `Replayer`. Two of them stop the node at its start, with a message that names both. A `Recorder` beside a `Replayer` writes the replayed events to a new recording.

<Rust>

## Futures of Another Runtime

A task may [await a future of another runtime](../reference/rust-api.md#differences-from-python) directly. Raio does not see the result of such a future, so a node that does this cannot be recorded or replayed. A `Recorder` and a `Replayer` stop the node when such a future first wakes a task:

```console
a task of the node awaits a future of another runtime, whose result raio does not see, so the node cannot be recorded or replayed; run the future with `spawn`
```

A future that `node.spawn` runs is recorded with its result.

</Rust>
<Python>

## Rust Nodes

A [`RustNode`](rust-and-python.md) takes its plugins in its own program, with `node.plugin` of the Rust API before `run_node`. Calling `plugin` on it in Python raises `TypeError`.

</Python>
