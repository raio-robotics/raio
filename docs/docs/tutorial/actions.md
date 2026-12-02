---
sidebar_position: 6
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
        print(f"received {self.inp.value} (physical: {raio.is_physical()})")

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
            "received {} (physical: {})",
            *self.inp.get().unwrap(),
            self.node.is_physical()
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
received 0.1 (physical: True)
received 0.2 (physical: True)
received 0.3 (physical: True)
```

</Python>
<Rust>

```console
$ cargo run
received 0.1 (physical: true)
received 0.2 (physical: true)
received 0.3 (physical: true)
```

</Rust>

<Python>

**`raio.is_physical()`** is true at a timestamp that came from the wall clock. Here it is true in `Listener` as well: the reading keeps its timestamp as it travels through the connection.

</Python>
<Rust>

**`node.is_physical()`** is true at a timestamp that came from the wall clock. Here it is true in `Listener` as well: the reading keeps its timestamp as it travels through the connection.

</Rust>

The timestamps of physical events differ from one run to the next, because they depend on when each value arrived. Everything that follows from them is deterministic again: given the same readings at the same timestamps, the app behaves the same.

An action can also trigger a [reaction](reactions.md), just as an input port can.

A task that reads an action ends only when the action is closed. A node whose action is never closed therefore never finishes on its own, and its app runs until it is shut down.

## Why a Thread

A node runs its tasks and reactions on a single thread, and that thread must not block: a node that is silent for five seconds is treated as failed (see [Shutdown](shutdown.md)). Work that blocks, such as reading from a device, therefore belongs in a thread of its own that reports through an action.

## Worker Threads

<Python>

**`raio.spawn`** runs a coroutine on a **worker thread** of the node's process and returns a `Task`. Awaiting the task gives the coroutine's result, which arrives as a physical event. The worker thread runs the coroutine on an asyncio event loop, so the coroutine may use `asyncio.sleep` and libraries built on asyncio, which do not work inside a task.

</Python>
<Rust>

**`node.spawn`** runs a future on a **worker thread** of the node's process and returns an `ExternalTask`. Awaiting it gives the future's output, which arrives as a physical event. The future and its output must be `Send + 'static`: a port or the `Node` cannot move to another thread.

</Rust>

Below, the task `work` of `Worker` spawns `compute`, which takes `200ms`, while the task `tick` ticks every `10ms`.

![Diagram of spawn.py](img/spawn.svg)

<Python>

```python title="spawn.py" {5-7,12}
import asyncio
import raio
from raio import MS, Node, task

async def compute(value):
    await asyncio.sleep(0.2)
    return value * 2

class Worker(Node):
    @task
    async def work(self):
        result = await raio.spawn(compute(21))
        print(f"got {result} at {raio.now()} (physical: {raio.is_physical()})")

    @task
    async def tick(self):
        for _ in range(3):
            print(f"tick at {await raio.wait(10 * MS)}")

raio.run(Worker())
```

</Python>
<Rust>

```rust title="src/main.rs" {5-8,25}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::time::Duration;

async fn compute(value: u64) -> u64 {
    std::thread::sleep(Duration::from_millis(200));
    value * 2
}

#[derive(Ports)]
struct Worker {
    node: Node,
}

#[node]
impl Worker {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn work(&self) {
        let result = self.node.spawn(compute(21)).await;
        println!(
            "got {result} at {} (physical: {})",
            self.node.now(),
            self.node.is_physical()
        );
    }

    #[task]
    async fn tick(&self) {
        for _ in 0..3 {
            println!("tick at {}", self.node.wait(10 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Worker::new);
    app.run();
}
```

</Rust>

<Python>

```console
$ python spawn.py
tick at 10ms
tick at 20ms
tick at 30ms
got 42 at 201772083ns (physical: True)
```

</Python>
<Rust>

```console
$ cargo run
tick at 10ms
tick at 20ms
tick at 30ms
got 42 at 204727584ns (physical: true)
```

</Rust>

The ticks keep their timestamps of `10ms`, `20ms` and `30ms` while `compute` runs: the node's thread is free, and a task that waits for a worker thread does not hold logical time back. The result arrives about `200ms` later by the wall clock, at a physical timestamp.

<Python>

The coroutine starts when `raio.spawn` is called, not when its task is awaited, so two coroutines spawned one after the other run at the same time. A new worker thread starts for a coroutine only if no worker thread is idle, and the node has at most one worker thread for each processor of the machine. A coroutine occupies its thread until it ends, so on a machine with 8 processors a ninth coroutine starts when one of the first eight has ended. The threads share Python's global interpreter lock: the worker thread runs in parallel with the node only while it sleeps, does I/O, or runs a library that releases the lock, such as numpy.

A coroutine on a worker thread cannot use the node: the functions of `raio` and the ports raise a `RuntimeError` there. What it needs goes in as arguments, and what it produces comes back as its result.

An error that the coroutine raises is raised again where its task is awaited, so a `try` around the `await` catches it. An error in a task that nothing awaits fails the node. A node finishes only when its spawned coroutines have ended too.

</Python>
<Rust>

The future starts when `node.spawn` is called, not when its `ExternalTask` is awaited, so two futures spawned one after the other run at the same time. A new worker thread starts for a future only if no worker thread is idle, and the node has at most one worker thread for each processor of the machine. A future that waits, for a timer or a channel, occupies no thread.

A future that can fail returns a `Result`, which the task receives like any other output. A panic of the future fails the node, whether or not a task awaits it. A node does not wait for a future whose `ExternalTask` was dropped.

</Rust>

An action and a worker thread both bring physical events into a node. An action takes a stream of values from a thread that the node starts itself; a worker thread suits a call that returns one result.

## Logical Results

<Python>

The result of a spawned coroutine arrives at a physical timestamp, which differs from run to run. **`logical=`** gives the result a logical timestamp instead: the result of `raio.spawn(coroutine, logical=d)` arrives exactly `d` after the timestamp of the call, however long the coroutine takes.

</Python>
<Rust>

The output of a spawned future arrives at a physical timestamp, which differs from run to run. **`node.spawn_logical`** gives the output a logical timestamp instead: the output of `node.spawn_logical(future, d)` arrives exactly `d` after the timestamp of the call, however long the future takes.

</Rust>

Below, `compute` takes about `5ms`, and `work` takes its result `25ms` after the call.

![Diagram of spawn_logical.py](img/spawn.svg)

<Python>

```python title="spawn_logical.py" {12}
import asyncio
import raio
from raio import MS, Node, task

async def compute(value):
    await asyncio.sleep(0.005)
    return value * 2

class Worker(Node):
    @task
    async def work(self):
        result = await raio.spawn(compute(21), logical=25 * MS)
        print(f"got {result} at {raio.now()} (physical: {raio.is_physical()})")

    @task
    async def tick(self):
        for _ in range(3):
            print(f"tick at {await raio.wait(10 * MS)}")

raio.run(Worker())
```

</Python>
<Rust>

```rust title="src/main.rs" {25}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::time::Duration;

async fn compute(value: u64) -> u64 {
    std::thread::sleep(Duration::from_millis(5));
    value * 2
}

#[derive(Ports)]
struct Worker {
    node: Node,
}

#[node]
impl Worker {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn work(&self) {
        let result = self.node.spawn_logical(compute(21), 25 * MS).await;
        println!(
            "got {result} at {} (physical: {})",
            self.node.now(),
            self.node.is_physical()
        );
    }

    #[task]
    async fn tick(&self) {
        for _ in 0..3 {
            println!("tick at {}", self.node.wait(10 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Worker::new);
    app.run();
}
```

</Rust>

<Python>

```console
$ python spawn_logical.py
tick at 10ms
tick at 20ms
got 42 at 25ms (physical: False)
tick at 30ms
```

</Python>
<Rust>

```console
$ cargo run
tick at 10ms
tick at 20ms
got 42 at 25ms (physical: false)
tick at 30ms
```

</Rust>

The result arrives at `25ms` on every run, and its timestamp is not physical. As with `wait`, a result whose call was at a physical timestamp is physical too.

A node cannot reach the timestamp of a result that it does not have yet. If `compute` took `200ms`, the ticks at `10ms` and `20ms` would still run on time, and the node would then wait: the result at `25ms` and the tick at `30ms` would run about `200ms` after the start by the wall clock. The nodes that receive this node's outputs wait in the same way. The duration is therefore chosen longer than the work takes at its slowest.

<Python>

The duration must be positive.

</Python>
<Rust>

The duration must be positive. A node does not wait for a future whose `ExternalTask` was dropped. An `ExternalTask` that is awaited after its timestamp gives the output at once.

</Rust>

A physical result suits a call whose duration has no bound, such as a request to a server. A logical result suits work with a known bound, and keeps the timestamps of the program the same on every run.
