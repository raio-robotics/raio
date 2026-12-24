---
sidebar_position: 7
---

# Actions

<LanguageSelector />

An **action** is an input that is fed from outside the app: a sensor driver, a socket, the keyboard. It takes no connection. Instead, any thread of the node's own process can send a value to it.

## Physical Events

A value sent to an action is a **physical event**: its timestamp is the time of the wall clock when the value arrives. Below, a thread stands in for a sensor driver and feeds the action `readings` of a `Sensor` node.

<Python>

The task `forward` starts the thread and then reads the action like an input port: **`async for`** yields each value as it arrives. The thread calls **`readings.send`** for each reading, and **`readings.close()`** when it has no more, which ends the loop in `forward`.

</Python>
<Rust>

The task `forward` takes a **handle** of the action and moves it into the thread, then reads the action like an input port: **`wait()`** yields each value as it arrives. The thread calls **`handle.send`** for each reading. When the thread ends, the handle is dropped, which closes the action and ends the loop in `forward`.

The value of an action is a `Payload` type, as the value of a port is: every type that implements serde's `Serialize` and `Deserialize` is one. It is serialized only for a [plugin](recording.md) of the node, such as a recorder. A `Result` is a `Payload` type only if its error is one, so a thread sends an error that cannot be serialized, such as `std::io::Error`, as its text: `handle.send(result.map_err(|error| error.to_string()))`.

</Rust>

![Diagram of action.py](img/action.svg)

<Python>

```python title="action.py" {7,13,19-20}
import threading
import time
import raio
from raio import Action, InputPort, Node, OutputPort, reaction, task

class Sensor(Node):
    readings = Action[float]()
    out = OutputPort[float]()

    @task
    async def forward(self):
        threading.Thread(target=self.read, daemon=True).start()
        async for reading in self.readings:
            self.out.set(reading)

    def read(self):
        for reading in (0.1, 0.2, 0.3):
            time.sleep(0.1)
            self.readings.send(reading)
        self.readings.close()

class Listener(Node):
    inp = InputPort[float]()

    @reaction(inp)
    def show(self):
        print(f"received {self.inp.value} at {raio.now()}")

sensor, listener = Sensor(), Listener()
raio.connect(sensor.out, listener.inp)
raio.run(sensor, listener)
```

</Python>
<Rust>

```rust title="src/main.rs" {7,22,26,29}
use raio::app::{Action, App, Builder, InputPort, Node, OutputPort, Ports, node};
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Sensor {
    readings: Action<f64>,
    out: OutputPort<f64>,
}

#[node]
impl Sensor {
    fn new(builder: &mut Builder) -> Self {
        Self {
            readings: builder.action(),
            out: builder.output(),
        }
    }

    #[task]
    async fn forward(&self) {
        let handle = self.readings.handle();
        thread::spawn(move || {
            for reading in [0.1, 0.2, 0.3] {
                thread::sleep(Duration::from_millis(100));
                handle.send(reading);
            }
        });
        while let Some((reading, _)) = self.readings.wait().await {
            self.out.set(*reading);
        }
    }
}

#[derive(Ports)]
struct Listener {
    node: Node,
    inp: InputPort<f64>,
}

#[node]
impl Listener {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            inp: builder.input(),
        }
    }

    #[reaction(inp)]
    fn show(&self) {
        println!(
            "received {} at {}",
            *self.inp.get().unwrap(),
            self.node.now()
        );
    }
}

fn main() {
    let mut app = App::new();
    let sensor = app.create_node(Sensor::new);
    let listener = app.create_node(Listener::new);
    app.connect(&sensor.out, &listener.inp);
    app.run();
}
```

</Rust>

<Python>

```console
$ python action.py
received 0.1 at 100542863ns
received 0.2 at 200631808ns
received 0.3 at 300772995ns
```

</Python>
<Rust>

```console
$ cargo run
received 0.1 at 100314177ns
received 0.2 at 200364872ns
received 0.3 at 300438715ns
```

</Rust>

Each reading has the time of the wall clock at which it arrived at the action, a little more than `100ms` after the one before. `Listener` receives it at that same timestamp: the reading keeps its timestamp as it travels through the connection.

A receiver cannot know in advance that a value with a timestamp from the wall clock will arrive. Such a value can therefore be a [late value](maxwait.md#late-values), also on a connection without a maxwait: if its receiver is at or past that timestamp when the value arrives, the receiver handles it one microstep after its current timestamp, and the value keeps its own. `Listener` has no other events, so no reading is late here.

The timestamps of physical events differ from one run to the next, because they depend on when each value arrived. Everything that follows from them is deterministic again: given the same readings at the same timestamps, the app behaves the same.

An action can also trigger a [reaction](reactions.md), just as an input port can.

A task that reads an action ends only when the action is closed. A node whose action is never closed therefore never finishes on its own, and its app runs until it is shut down.

## Why a Thread

A node runs its tasks and reactions on a single thread, and that thread must not block: a node that is silent for five seconds is treated as failed (see [Shutdown](shutdown.md)). Work that blocks, such as reading from a device, therefore belongs in a thread of its own that reports through an action. Work whose result a task awaits, such as a request to a server, runs on a [worker thread](worker-threads.md).
