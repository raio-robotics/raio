---
sidebar_position: 4
---

# Maxwait

<LanguageSelector />

A receiver handles a timestamp only once it knows that its sender will send nothing at or before it, so [a slow sender holds its receiver back](connections.md#waiting-for-the-sender). A **maxwait** is the longest that a receiver waits for a sender, on the wall clock. A connection may have one, and a node may have one for the connections into it.

The programs of this page are [examples](../reference/examples.md) of the repository, and each command runs one from the directory of the repository:

```bash
git clone https://github.com/raio-robotics/raio
cd raio
```

## Maxwait of a Connection

With a maxwait, the receiver handles a timestamp once the sender will send nothing at or before it, or once the wall clock has reached the timestamp plus the maxwait, whichever comes first. A maxwait is zero or more, and with a maxwait of zero the receiver does not wait.

<Python>

Below, `Planner` is busy for `400ms` at `1ms`, and then sends one plan at `1ms` and another at `2ms`. `Controller` has a task of its own that runs every millisecond. The connection is made with **`maxwait=10 * MS`**.

</Python>
<Rust>

Below, `Planner` is busy for `400ms` at `1ms`, and then sends one plan at `1ms` and another at `2ms`. `Controller` has a task of its own that runs every millisecond. The connection is made with **`.maxwait(10 * MS)`**.

</Rust>

![Diagram of maxwait.py](img/maxwait.svg)

<Python>

```python title="python/examples/maxwait.py" {31,37}
import time

import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task


class Planner(Node):
    out = OutputPort[str]()

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        # The planner is busy for much longer than the maxwait of its connection.
        time.sleep(0.4)
        self.out.set("plan 1")
        await raio.wait(1 * MS)
        self.out.set("plan 2")


class Controller(Node):
    inp = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(1 * MS)}")

    @reaction(inp)
    def show(self):
        # A value is late when its timestamp is earlier than the current one.
        lateness = "late" if self.inp.timestamp < raio.now() else "on time"
        print(f"received {self.inp.value} of {self.inp.timestamp} at {raio.now()}, {lateness}")


planner, controller = Planner(), Controller()
# The controller waits for the planner no longer than 10ms on the wall clock.
raio.connect(planner.out, controller.inp, maxwait=10 * MS)
raio.run(planner, controller)
```

```console
$ python python/examples/maxwait.py
control at 1ms
control at 2ms
control at 3ms
received plan 1 of 1ms at (3ms, 1), late
received plan 2 of 2ms at (3ms, 2), late
```

</Python>
<Rust>

```rust title="core/examples/maxwait.rs" {56,58,72-73}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        // The planner is busy for much longer than the maxwait of its connection.
        thread::sleep(Duration::from_millis(400));
        self.out.set("plan 1".to_string());
        self.node.wait(1 * MS).await;
        self.out.set("plan 2".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    input: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            input: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(1 * MS).await);
        }
    }

    #[reaction(input)]
    fn show(&self) {
        let (plan, timestamp) = self.input.latest().unwrap();
        // A value is late when its timestamp is earlier than the current one.
        let lateness = match timestamp < self.node.now() {
            true => "late",
            false => "on time",
        };
        let now = self.node.now();
        println!("received {} of {timestamp} at {now}, {lateness}", *plan);
    }
}

fn main() {
    let mut app = App::new();
    let planner = app.create_node(Planner::new);
    let controller = app.create_node(Controller::new);
    // The controller waits for the planner no longer than 10ms on the wall clock.
    app.connect(&planner.out, &controller.input)
        .maxwait(10 * MS);
    app.run();
}
```

```console
$ cargo run --example maxwait
control at 1ms
control at 2ms
control at 3ms
received plan 1 of 1ms at (3ms, 1), late
received plan 2 of 2ms at (3ms, 2), late
```

</Rust>

`Controller` waited for `Planner` until the wall clock reached `11ms`, which is `1ms` plus the maxwait, and then handled `1ms` without it. It had handled `3ms` long before the plans arrived. Without the maxwait, it would have handled `1ms` only after the `400ms` in which `Planner` was busy.

The output does not show the wait itself. A `control` that also prints `physical_now()` shows it, with digits that differ in every run: `control at 1ms, wall clock at 11081222ns`.

<Python>

A connection may have both a maxwait and a delay, as in `raio.connect(planner.out, controller.inp, maxwait=10 * MS, delay=50 * MS)`. A maxwait below zero raises `ValueError`.

In [fast-forward mode](../concepts/time.md#fast-forward), a maxwait has no effect on a Python node: the node waits for its sender without limit. A [`RustNode`](rust-and-python.md) in such an app does not run in fast-forward mode, and keeps its maxwait.

</Python>
<Rust>

A connection may have both a maxwait and a delay, as in `app.connect(&planner.out, &controller.input).maxwait(10 * MS).delay(50 * MS)`. An app that gives a connection a maxwait below zero does not start.

</Rust>

## Late Values

<Python>

The two plans are **late values**. A value is late when its receiver is at or past the timestamp that the value was sent for: the first plan was sent for `1ms`, and `Controller` was at `3ms` when it arrived. A node handles a late value one [microstep](../concepts/time.md#microsteps) after its current timestamp, here at `(3ms, 1)`. The value keeps its own timestamp, which is **`inp.timestamp`**, so `show` recognises a late value by a timestamp that is earlier than the current one.

</Python>
<Rust>

The two plans are **late values**. A value is late when its receiver is at or past the timestamp that the value was sent for: the first plan was sent for `1ms`, and `Controller` was at `3ms` when it arrived. A node handles a late value one [microstep](../concepts/time.md#microsteps) after its current timestamp, here at `(3ms, 1)`. The value keeps its own timestamp, which **`input.latest()`** returns with the value, so `show` recognises a late value by a timestamp that is earlier than the current one.

</Rust>

A node handles one value of a connection per timestamp. Several late values are handled in the order in which they were sent, one microstep apart: the second plan is handled at `(3ms, 2)`. A value that is not late is handled at its own timestamp, and a late value that still waits for that timestamp is handled one microstep after it. A late value that arrives after its receiver has shut down is not handled.

A node handles the timestamp of a late value as it handles any other, so it waits for its other senders there too.

The receivers of a node that went on without a sender do not get a late value because of it. They wait for that node as for any sender, also while it handles a late value. A maxwait on their own connection limits that wait, and it has to be longer than the first maxwait to keep the node's values on time.

## Maxwait of a Node

Each connection has its own maxwait, and a node with several inputs handles a timestamp once it waits for none of its senders any longer. It waits without limit for the sender of a connection that has no maxwait.

<Python>

A node may have a maxwait too, set with **`node.maxwait(duration)`** before `raio.run`. Every connection into the node that has no maxwait of its own takes the maxwait of the node.

</Python>
<Rust>

A node may have a maxwait too, set with **`.maxwait(duration)`** on what `app.create_node` returns. Every connection into the node that has no maxwait of its own takes the maxwait of the node.

</Rust>

Below, `Controller` has a maxwait of `100ms` and two planners, each of which sends a plan at `1ms`. The slow planner is busy for `400ms` before it sends.

![Diagram of maxwait_node.py](img/maxwait_node.svg)

<Python>

```python title="python/examples/maxwait_node.py" {46}
import time

import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task


class Planner(Node):
    out = OutputPort[str]()

    def __init__(self, busy_seconds: float):
        self.busy_seconds = busy_seconds

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        time.sleep(self.busy_seconds)
        self.out.set("plan")


class Controller(Node):
    fast = InputPort[str]()
    slow = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(1 * MS)}")

    @reaction(fast)
    def show_fast(self):
        self.show("fast", self.fast)

    @reaction(slow)
    def show_slow(self):
        self.show("slow", self.slow)

    def show(self, name: str, port: InputPort[str]):
        # A value is late when its timestamp is earlier than the current one.
        lateness = "late" if port.timestamp < raio.now() else "on time"
        print(f"received {name} {port.value} of {port.timestamp}, {lateness}")


# The slow planner is busy for much longer than the maxwait of the controller.
fast, slow, controller = Planner(0), Planner(0.4), Controller()
# The controller waits for each of its planners no longer than 100ms on the wall clock.
controller.maxwait(100 * MS)
raio.connect(fast.out, controller.fast)
raio.connect(slow.out, controller.slow)
raio.run(fast, slow, controller)
```

```console
$ python python/examples/maxwait_node.py
control at 1ms
received fast plan of 1ms, on time
control at 2ms
control at 3ms
received slow plan of 1ms, late
```

</Python>
<Rust>

```rust title="core/examples/maxwait_node.rs" {82}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
    out: OutputPort<String>,
    busy: Duration,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder, busy: Duration) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
            busy,
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        thread::sleep(self.busy);
        self.out.set("plan".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    fast: InputPort<String>,
    slow: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            fast: builder.input(),
            slow: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(1 * MS).await);
        }
    }

    #[reaction(fast)]
    fn show_fast(&self) {
        self.show("fast", &self.fast);
    }

    #[reaction(slow)]
    fn show_slow(&self) {
        self.show("slow", &self.slow);
    }

    fn show(&self, name: &str, input: &InputPort<String>) {
        let (plan, timestamp) = input.latest().unwrap();
        // A value is late when its timestamp is earlier than the current one.
        let lateness = match timestamp < self.node.now() {
            true => "late",
            false => "on time",
        };
        println!("received {name} {} of {timestamp}, {lateness}", *plan);
    }
}

fn main() {
    let mut app = App::new();
    let fast = app.create_node(|builder| Planner::new(builder, Duration::ZERO));
    // The slow planner is busy for much longer than the maxwait of the controller.
    let slow = app.create_node(|builder| Planner::new(builder, Duration::from_millis(400)));
    // The controller waits for each of its planners no longer than 100ms on the wall clock.
    let controller = app.create_node(Controller::new).maxwait(100 * MS);
    app.connect(&fast.out, &controller.fast);
    app.connect(&slow.out, &controller.slow);
    app.run();
}
```

```console
$ cargo run --example maxwait_node
control at 1ms
received fast plan of 1ms, on time
control at 2ms
control at 3ms
received slow plan of 1ms, late
```

</Rust>

`Controller` waited for both planners at `1ms`. The fast plan arrived within the maxwait, so `Controller` handled it at `1ms`. It went on without the slow planner once the wall clock had reached `101ms`, and the slow plan is late.

<Python>

A connection's own maxwait takes precedence: with `raio.connect(slow.out, controller.slow, maxwait=Time.ZERO)`, `Controller` does not wait for the slow planner, whatever its own maxwait. A physical connection takes no maxwait from its node, and a node's maxwait has no effect on the connections out of the node. A node's maxwait below zero raises `ValueError`.

A [`RustNode`](rust-and-python.md) gets its maxwait in the same way, in the Python app. A maxwait that its Rust program sets has no effect.

</Python>
<Rust>

A connection's own maxwait takes precedence: with `app.connect(&slow.out, &controller.slow).maxwait(Time::ZERO)`, `Controller` does not wait for the slow planner, whatever its own maxwait. A physical connection takes no maxwait from its node, and a node's maxwait has no effect on the connections out of the node. An app that gives a node a maxwait below zero does not start.

`.maxwait` has no effect on a node of the function [`create_node`](rust-and-python.md), which joins an app that another program launches. A `RustNode` in a Python app gets its maxwait in the Python app.

</Rust>

A maxwait trades determinism against waiting. See [Consistency and Availability](../concepts/consistency-and-availability.md) for how to choose one.
