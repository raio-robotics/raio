---
sidebar_position: 10
---

# Shutdown

<LanguageSelector />

There are four ways for an app to end:

- **Completion**: every node has finished its tasks.
- **Shutdown request**: a node asks the app to shut down.
- **Interrupt**: the user presses Ctrl-C.
- **Failure**: a node fails.

## Completion

A node finishes when all of its tasks have ended, and an app is over when every node has finished. The programs of the previous pages all end this way.

<Python>

A node that has a `shutdown` method runs it when it finishes on its own, too, at its last timestamp.

</Python>
<Rust>

A node that finishes on its own closes its output ports, and its receivers stop waiting for it.

</Rust>

## Shutdown Request

An app whose nodes run forever needs another way to stop. Below, `Ticker` never ends on its own, and requests a shutdown once it has sent its third value.

<Python>

**`raio.request_shutdown()`** asks every node of the app to shut down at one timestamp. A node that has a **`shutdown`** method runs it once, at that timestamp.

</Python>
<Rust>

**`node.request_shutdown()`** asks every node of the app to shut down at one timestamp. A node that has a method marked **`#[shutdown]`** runs it once, at that timestamp.

</Rust>

![Diagram of shutdown.py](img/shutdown.svg)

<Python>

```python title="shutdown.py" {14,17,27}
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Ticker(Node):
    out = OutputPort[int]()

    @task
    async def tick(self):
        count = 0
        while True:
            await raio.wait(1 * MS)
            self.out.set(count)
            if count == 2:
                raio.request_shutdown()
            count += 1

    def shutdown(self):
        print(f"ticker shut down at {raio.now()}")

class Listener(Node):
    inp = InputPort[int]()

    @reaction(inp)
    def show(self):
        print(f"received {self.inp.value} at {raio.now()}")

    def shutdown(self):
        print(f"listener shut down at {raio.now()}")

ticker, listener = Ticker(), Listener()
raio.connect(ticker.out, listener.inp)
raio.run(ticker, listener)
```

</Python>
<Rust>

```rust title="src/main.rs" {26,32,62}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

#[derive(Ports)]
struct Ticker {
    node: Node,
    out: OutputPort<i64>,
}

#[node]
impl Ticker {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn tick(&self) {
        let mut count = 0;
        loop {
            self.node.wait(1 * MS).await;
            self.out.set(count);
            if count == 2 {
                self.node.request_shutdown();
            }
            count += 1;
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        println!("ticker shut down at {}", self.node.now());
    }
}

#[derive(Ports)]
struct Listener {
    node: Node,
    inp: InputPort<i64>,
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

    #[shutdown]
    fn shutdown(&self) {
        println!("listener shut down at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    let ticker = app.create_node(Ticker::new);
    let listener = app.create_node(Listener::new);
    app.connect(&ticker.out, &listener.inp);
    app.run();
}
```

</Rust>

<Python>

```console
$ python shutdown.py
received 0 at 1ms
received 1 at 2ms
received 2 at 3ms
ticker shut down at (3ms, 1)
listener shut down at (3ms, 1)
```

</Python>
<Rust>

```console
$ cargo run
received 0 at 1ms
received 1 at 2ms
received 2 at 3ms
ticker shut down at (3ms, 1)
listener shut down at (3ms, 1)
```

</Rust>

Both nodes shut down at `(3ms, 1)`. A timestamp is a time and a **microstep**, and `(3ms, 1)` is one microstep after `3ms`. The request is for the timestamp one microstep after the call: the shutdown comes after everything else that happens at `3ms`, so the listener still receives the last value.

### Shutdown After a Delay

<Python>

**`raio.request_shutdown_after(delay)`** asks for the shutdown at the timestamp of the call plus `delay`. The nodes run on until that timestamp. With `raio.request_shutdown_after(20 * MS)` in place of `raio.request_shutdown()` above, the ticker asks at `3ms` for a shutdown at `23ms`. It sends a value each millisecond up to `22ms`, and both nodes shut down at `23ms`.

</Python>
<Rust>

**`node.request_shutdown_after(delay)`** asks for the shutdown at the timestamp of the call plus `delay`. The nodes run on until that timestamp. With `self.node.request_shutdown_after(20 * MS)` in place of `self.node.request_shutdown()` above, the ticker asks at `3ms` for a shutdown at `23ms`. It sends a value each millisecond up to `22ms`, and both nodes shut down at `23ms`.

</Rust>

A node cannot shut down at a timestamp that it has already reached. The **coordinator** of the app, which runs in the process that started the app, therefore sends the requested timestamp to every node. A node that is before it stays before it. A node that is at it or past it answers with the timestamp one microstep after its own. The app shuts down at the latest answer, which is then later than requested, and the coordinator prints a warning.

Below, `Planner` asks at `1ms` for a shutdown `20ms` later, at `21ms`. It first works for 300 ms, so it is [behind its wall clock](timers.md#logical-time-during-work) by that much when it asks. `Clock` does not wait for the planner. It follows its own wall clock, and has been at `50ms` for a quarter of a second by then.

![Diagram of late_shutdown.py](img/late_shutdown.svg)

<Python>

```python title="late_shutdown.py" {9,10,18}
import time
import raio
from raio import MS, S, Node, task

class Planner(Node):
    @task
    async def plan(self):
        await raio.wait(1 * MS)
        time.sleep(0.3)
        raio.request_shutdown_after(20 * MS)

    def shutdown(self):
        print(f"planner shut down at {raio.now()}")

class Clock(Node):
    @task
    async def tick(self):
        await raio.wait(50 * MS)
        while True:
            print(f"tick at {raio.now()}")
            await raio.wait(1 * S)

    def shutdown(self):
        print(f"clock shut down at {raio.now()}")

raio.run(Planner(), Clock())
```

</Python>
<Rust>

```rust title="src/main.rs" {22,23,47}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::{MS, S};
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        thread::sleep(Duration::from_millis(300));
        self.node.request_shutdown_after(20 * MS);
    }

    #[shutdown]
    fn shutdown(&self) {
        println!("planner shut down at {}", self.node.now());
    }
}

#[derive(Ports)]
struct Clock {
    node: Node,
}

#[node]
impl Clock {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn tick(&self) {
        self.node.wait(50 * MS).await;
        loop {
            println!("tick at {}", self.node.now());
            self.node.wait(1 * S).await;
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        println!("clock shut down at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Planner::new);
    app.create_node(Clock::new);
    app.run();
}
```

</Rust>

<Python>

```console
$ python late_shutdown.py
tick at 50ms
warning: the app shuts down at (50ms, 1) and not at 21ms as requested: node 2 was at or past 21ms when it was asked
planner shut down at (50ms, 1)
clock shut down at (50ms, 1)
```

</Python>
<Rust>

```console
$ cargo run
tick at 50ms
warning: the app shuts down at (50ms, 1) and not at 21ms as requested: node 2 was at or past 21ms when it was asked
planner shut down at (50ms, 1)
clock shut down at (50ms, 1)
```

</Rust>

The clock was at `50ms` when the coordinator asked it, so both nodes shut down at `(50ms, 1)` and not at `21ms`. The warning is one line on the standard error. It names the node with the latest answer by its id, the number that a [diagram](diagram.md#reading-a-diagram) shows in the corner of the node.

A node never runs ahead of its wall clock. So every node is before the requested timestamp, and the app shuts down at it in every run, when `delay` is longer than the time by which the node that asks is behind its wall clock plus the time that the request takes to reach every node through the coordinator. With a shorter delay, a node with events of its own, such as a timer, can be at or past the requested timestamp. The timestamp of the shutdown then differs between runs.

When several nodes ask, the first request that reaches the coordinator gives the timestamp. The coordinator ignores the later ones, without a warning.

<Python>

`raio.request_shutdown()` asks for the timestamp one microstep after the call. A node with events of its own, such as a timer, can be at that timestamp or past it in any run. The app then shuts down later in the same way, without a warning. In `shutdown.py` above, the listener handles only the values of the ticker, so it is never past the ticker: that app shuts down at `(3ms, 1)` in every run.

In [fast-forward mode](../concepts/time.md#fast-forward) a node does not follow its wall clock, so a node with events of its own can be past the requested timestamp whatever the delay.

</Python>
<Rust>

`node.request_shutdown()` asks for the timestamp one microstep after the call. A node with events of its own, such as a timer, can be at that timestamp or past it in any run. The app then shuts down later in the same way, without a warning. In the first program above, the listener handles only the values of the ticker, so it is never past the ticker: that app shuts down at `(3ms, 1)` in every run.

A node in [fast-forward mode](../concepts/time.md#fast-forward) does not follow its wall clock, so such a node with events of its own can be past the requested timestamp whatever the delay.

</Rust>

## Interrupt

When the user presses Ctrl-C, every node runs its shutdown method at once. The nodes then stop at different timestamps. A node shuts down at the time of its wall clock, or at the timestamp of its next event if that is earlier: a value that it holds while it waits for another sender, or a timer that has not run. It does not handle that event. A second Ctrl-C ends nodes that are still shutting down.

## Failure

A node fails when one of its tasks or reactions raises an error, or when its process dies. When a node fails, the coordinator shuts down the other nodes and reports the node that failed. A node also counts as failed if it is silent for five seconds: each node tells the coordinator twice a second that it is alive, and a node whose thread is blocked cannot.

<Python>

The other nodes run their `shutdown` methods; the node that failed does not. The error of the failed node is printed, and `raio.run` raises a `RuntimeError` that names it, such as `node 1 (Ticker) exited with status 1`.

</Python>
<Rust>

The other nodes run their shutdown functions; the node that failed does not.

</Rust>

So nothing in a node may block its thread for that long: not a task, a reaction, or its shutdown method. See [Actions](actions.md#why-a-thread) for where blocking work belongs.
