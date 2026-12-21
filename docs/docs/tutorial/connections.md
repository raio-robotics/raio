---
sidebar_position: 3
---

# Connections

<LanguageSelector />

A **connection** sends every value of an output port to an input port. By default the value arrives at the timestamp at which it was sent.

An output port may have any number of connections, each with its own settings, and every connected input receives every value. An input port has exactly one connection. The two nodes are separate processes, so the receiver gets a copy of each value, never the sender's own object.

## Waiting for the Sender

A receiver handles a timestamp only once it knows that its sender will send nothing at or before that timestamp. This is what keeps the order of events the same in every run. It also means that a slow sender holds its receiver back, even in work that has nothing to do with the sender.

Below, `Planner` is busy for `400ms` at `1ms`. `Controller` has a task of its own that ticks every millisecond and prints its lag.

![Diagram of slow_sender.py](img/slow_sender.svg)

<Python>

```python title="slow_sender.py" {11,28}
import time
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Planner(Node):
    out = OutputPort[str]()

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        time.sleep(0.4)
        self.out.set("plan")

class Controller(Node):
    inp = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            now = await raio.wait(1 * MS)
            print(f"control at {now}, lag {raio.physical_now() - now}")

    @reaction(inp)
    def show(self):
        print(f"received {self.inp.value} at {raio.now()}")

planner, controller = Planner(), Controller()
raio.connect(planner.out, controller.inp)
raio.run(planner, controller)
```

</Python>
<Rust>

```rust title="src/main.rs" {24,66}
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
        thread::sleep(Duration::from_millis(400));
        self.out.set("plan".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    inp: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            inp: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            let now = self.node.wait(1 * MS).await;
            println!("control at {now}, lag {}", self.node.physical_now() - now);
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
    let planner = app.create_node(Planner::new);
    let controller = app.create_node(Controller::new);
    app.connect(&planner.out, &controller.inp);
    app.run();
}
```

</Rust>

<Python>

```console
$ python slow_sender.py
control at 1ms, lag 401515375ns
received plan at 1ms
control at 2ms, lag 400837625ns
control at 3ms, lag 399856542ns
```

</Python>
<Rust>

```console
$ cargo run
control at 1ms, lag 402040791ns
received plan at 1ms
control at 2ms, lag 401122791ns
control at 3ms, lag 400134541ns
```

</Rust>

`Controller` could not handle `1ms` until `Planner` had finished it, so every tick is `400ms` late. Once `Planner` has finished and its output has closed, `Controller` waits for it no longer.

## Delays

A connection may have a **delay**, which shifts every value later in logical time. A delay is zero or more.

<Python>

Below, `Sender` sets its output at `1ms`, and the connection is made with **`delay=10 * MS`**.

</Python>
<Rust>

Below, `Sender` sets its output at `1ms`, and the connection is made with **`.delay(10 * MS)`**.

</Rust>

![Diagram of delay.py](img/delay.svg)

<Python>

```python title="delay.py" {20}
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Sender(Node):
    out = OutputPort[str]()

    @task
    async def send(self):
        await raio.wait(1 * MS)
        self.out.set("hello")

class Listener(Node):
    inp = InputPort[str]()

    @reaction(inp)
    def show(self):
        print(f"{self.inp.value} at {raio.now()}")

sender, listener = Sender(), Listener()
raio.connect(sender.out, listener.inp, delay=10 * MS)
raio.run(sender, listener)
```

</Python>
<Rust>

```rust title="src/main.rs" {51}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

#[derive(Ports)]
struct Sender {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Sender {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn send(&self) {
        self.node.wait(1 * MS).await;
        self.out.set("hello".to_string());
    }
}

#[derive(Ports)]
struct Listener {
    node: Node,
    inp: InputPort<String>,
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
        println!("{} at {}", *self.inp.get().unwrap(), self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    let sender = app.create_node(Sender::new);
    let listener = app.create_node(Listener::new);
    app.connect(&sender.out, &listener.inp).delay(10 * MS);
    app.run();
}
```

</Rust>

<Python>

```console
$ python delay.py
hello at 11ms
```

</Python>
<Rust>

```console
$ cargo run
hello at 11ms
```

</Rust>

The value arrives at `11ms`: the timestamp at which it was sent, plus the delay.

A delay also decides how far a receiver may run ahead of its sender. With a delay of `10ms`, the receiver may be up to `10ms` ahead, because nothing the sender does now can reach it sooner. A slow sender therefore holds the receiver back less.

<Python>

In the app of `Planner` and `Controller` above, making the connection with `delay=50 * MS` gives this:

</Python>
<Rust>

In the app of `Planner` and `Controller` above, making the connection with `.delay(50 * MS)` gives this:

</Rust>

<Python>

```console
$ python slow_sender.py
control at 1ms, lag 128083ns
control at 2ms, lag 137708ns
control at 3ms, lag 112541ns
received plan at 51ms
```

</Python>
<Rust>

```console
$ cargo run
control at 1ms, lag 118667ns
control at 2ms, lag 125875ns
control at 3ms, lag 116875ns
received plan at 51ms
```

</Rust>

The control loop now keeps its rate, with a lag of a fraction of a millisecond, while the planner is still working. The price is that the plan arrives `50ms` later in logical time, at `51ms`.

## Maxwait

A connection may have a **maxwait**: the longest that the receiver waits for the sender, on the wall clock. The receiver handles a timestamp once the sender will send nothing at or before it, or once the wall clock has reached the timestamp plus the maxwait, whichever comes first. A maxwait is zero or more, and with a maxwait of zero the receiver does not wait.

<Python>

Below is the app of `Planner` and `Controller` again, with the connection made with **`maxwait=10 * MS`**. `Controller` also compares **`inp.timestamp`**, the timestamp of the plan, with `raio.now()`.

</Python>
<Rust>

Below is the app of `Planner` and `Controller` again, with the connection made with **`.maxwait(10 * MS)`**. `Controller` also compares the timestamp of the plan, which **`inp.latest()`** returns with the value, with `node.now()`.

</Rust>

![Diagram of maxwait.py](img/maxwait.svg)

<Python>

```python title="maxwait.py" {25-26,29}
import time
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Planner(Node):
    out = OutputPort[str]()

    @task
    async def plan(self):
        await raio.wait(1 * MS)
        time.sleep(0.4)
        self.out.set("plan")

class Controller(Node):
    inp = InputPort[str]()

    @task
    async def control(self):
        for _ in range(3):
            now = await raio.wait(1 * MS)
            print(f"control at {now}, lag {raio.physical_now() - now}")

    @reaction(inp)
    def show(self):
        lateness = "late" if self.inp.timestamp < raio.now() else "on time"
        print(f"received {self.inp.value} of {self.inp.timestamp} at {raio.now()}, {lateness}")

planner, controller = Planner(), Controller()
raio.connect(planner.out, controller.inp, maxwait=10 * MS)
raio.run(planner, controller)
```

</Python>
<Rust>

```rust title="src/main.rs" {54-60,68}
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
        thread::sleep(Duration::from_millis(400));
        self.out.set("plan".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    inp: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            inp: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            let now = self.node.wait(1 * MS).await;
            println!("control at {now}, lag {}", self.node.physical_now() - now);
        }
    }

    #[reaction(inp)]
    fn show(&self) {
        let (plan, timestamp) = self.inp.latest().unwrap();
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
    app.connect(&planner.out, &controller.inp).maxwait(10 * MS);
    app.run();
}
```

</Rust>

<Python>

```console
$ python maxwait.py
control at 1ms, lag 10061264ns
control at 2ms, lag 10033691ns
control at 3ms, lag 10022998ns
received plan of 1ms at (3ms, 1), late
```

</Python>
<Rust>

```console
$ cargo run
control at 1ms, lag 10024514ns
control at 2ms, lag 10015811ns
control at 3ms, lag 10013730ns
received plan of 1ms at (3ms, 1), late
```

</Rust>

`Controller` waited for `Planner` until the wall clock reached `11ms`, which is `1ms` plus the maxwait, and then handled `1ms` without it. Every tick has a lag of `10ms`, where it had `400ms` without the maxwait.

The plan is a **late value**. A value is late when its receiver is at or past the timestamp that the value was sent for: the plan was sent for `1ms`, and `Controller` was at `3ms` when it arrived. A node handles a late value one [microstep](../concepts/time.md#microsteps) after its current timestamp, here at `(3ms, 1)`. The value keeps its own timestamp, `1ms`, so a task recognises a late value by a timestamp that is earlier than the current one.

A node handles the timestamp of a late value as it handles any other, so it waits for its other senders there too. A node handles one value of a connection per timestamp. Several late values are handled in the order in which they were sent, one microstep apart. A value that is not late is handled at its own timestamp, and a late value that still waits for that timestamp is handled one microstep after it. A late value that arrives after its receiver has shut down is not handled.

Each connection has its own maxwait, and a node with several inputs handles a timestamp once the rule above holds for every one of its connections. It waits without limit for the sender of a connection that has no maxwait.

<Python>

A node may have a maxwait too, set with **`controller.maxwait(10 * MS)`** before `raio.run`. Every connection into the node that has no maxwait of its own takes the maxwait of the node. A connection with `maxwait=Time.ZERO` therefore does not wait, whatever the maxwait of its node. A physical connection takes no maxwait from its node, and a node's maxwait has no effect on the connections out of the node. The example [`maxwait_node.py`](../reference/examples.md) has a controller with a maxwait and two planners.

</Python>
<Rust>

A node may have a maxwait too, set with **`app.create_node(Controller::new).maxwait(10 * MS)`**. Every connection into the node that has no maxwait of its own takes the maxwait of the node. A connection with `.maxwait(Time::ZERO)` therefore does not wait, whatever the maxwait of its node. A physical connection takes no maxwait from its node, and a node's maxwait has no effect on the connections out of the node. The example [`maxwait_node.rs`](../reference/examples.md) has a controller with a maxwait and two planners.

</Rust>

The receivers of a node that went on without a sender do not get a late value because of it. They wait for that node as for any sender, also while it handles a late value. A maxwait on their own connection limits that wait, and it has to be longer than the first maxwait to keep the node's values on time.

<Python>

A connection may have both a maxwait and a delay, as in `raio.connect(planner.out, controller.inp, maxwait=10 * MS, delay=50 * MS)`. A maxwait below zero raises `ValueError`, for a connection and for a node.

In [fast-forward mode](../concepts/time.md#fast-forward), a maxwait has no effect on a Python node: the node waits for its sender without limit. A [`RustNode`](rust-and-python.md) in such an app does not run in fast-forward mode, and keeps its maxwait.

</Python>
<Rust>

A connection may have both a maxwait and a delay, as in `app.connect(&planner.out, &controller.inp).maxwait(10 * MS).delay(50 * MS)`. An app that gives a connection or a node a maxwait below zero does not start.

</Rust>

## Loops

Connections may form a loop, in which a node's output finds its way back to one of its own inputs. A loop should have a delay somewhere in it.

Below, `Ping` sends a count, and `Pong` adds one and replies at the same timestamp. The reply travels over the connection from `Pong` back to `Ping`, which has a delay of `10ms`.

![Diagram of loop.py](img/loop.svg)

<Python>

```python title="loop.py" {27}
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Ping(Node):
    inp = InputPort[int]()
    out = OutputPort[int]()

    @task
    async def ping(self):
        await raio.wait(1 * MS)
        count = 0
        for _ in range(3):
            self.out.set(count)
            count = await self.inp
            print(f"ping got {count} at {raio.now()}")

class Pong(Node):
    inp = InputPort[int]()
    out = OutputPort[int]()

    @reaction(inp)
    def pong(self):
        self.out.set(self.inp.value + 1)

ping, pong = Ping(), Pong()
raio.connect(ping.out, pong.inp)
raio.connect(pong.out, ping.inp, delay=10 * MS)
raio.run(ping, pong)
```

</Python>
<Rust>

```rust title="src/main.rs" {60}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

#[derive(Ports)]
struct Ping {
    node: Node,
    inp: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Ping {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            inp: builder.input(),
            out: builder.output(),
        }
    }

    #[task]
    async fn ping(&self) {
        self.node.wait(1 * MS).await;
        let mut count = 0;
        for _ in 0..3 {
            self.out.set(count);
            let (reply, _) = self.inp.wait().await.unwrap();
            count = *reply;
            println!("ping got {count} at {}", self.node.now());
        }
    }
}

#[derive(Ports)]
struct Pong {
    inp: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Pong {
    fn new(builder: &mut Builder) -> Self {
        Self {
            inp: builder.input(),
            out: builder.output(),
        }
    }

    #[reaction(inp)]
    fn pong(&self) {
        self.out.set(*self.inp.get().unwrap() + 1);
    }
}

fn main() {
    let mut app = App::new();
    let ping = app.create_node(Ping::new);
    let pong = app.create_node(Pong::new);
    app.connect(&ping.out, &pong.inp);
    app.connect(&pong.out, &ping.inp).delay(10 * MS);
    app.run();
}
```

</Rust>

<Python>

```console
$ python loop.py
ping got 1 at 11ms
ping got 2 at 21ms
ping got 3 at 31ms
```

</Python>
<Rust>

```console
$ cargo run
ping got 1 at 11ms
ping got 2 at 21ms
ping got 3 at 31ms
```

</Rust>

Each round of the loop takes exactly the delay, so the replies arrive at `11ms`, `21ms` and `31ms`.

:::note

In a loop without a delay, each node waits for the other before it handles a timestamp, and the app makes no progress. A maxwait on one of the loop's connections lets such a loop make progress too, but every value that arrives over that connection is late.

:::

## Physical Connections

A **physical connection** gives each value a timestamp from the receiver's own clock at the moment the value arrives. The receiver never waits for the sender, so a loop that contains a physical connection needs no delay. A physical connection takes no delay and no maxwait of its own: an app that gives it either does not start.

<Python>

The app below is the loop above with **`physical=True`** in place of the delay. `Ping` prints **`raio.now()`** for each reply, the timestamp at which the reply arrived.

</Python>
<Rust>

The app below is the loop above with **`.physical()`** in place of the delay. `Ping` prints **`node.now()`** for each reply, the timestamp at which the reply arrived.

</Rust>

![Diagram of physical.py](img/physical.svg)

<Python>

```python title="physical.py" {15,27}
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task

class Ping(Node):
    inp = InputPort[int]()
    out = OutputPort[int]()

    @task
    async def ping(self):
        count = 0
        for _ in range(3):
            await raio.wait(1 * MS)
            self.out.set(count)
            count = await self.inp
            print(f"ping got {count} at {raio.now()}")

class Pong(Node):
    inp = InputPort[int]()
    out = OutputPort[int]()

    @reaction(inp)
    def pong(self):
        self.out.set(self.inp.value + 1)

ping, pong = Ping(), Pong()
raio.connect(ping.out, pong.inp)
raio.connect(pong.out, ping.inp, physical=True)
raio.run(ping, pong)
```

</Python>
<Rust>

```rust title="src/main.rs" {29,60}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

#[derive(Ports)]
struct Ping {
    node: Node,
    inp: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Ping {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            inp: builder.input(),
            out: builder.output(),
        }
    }

    #[task]
    async fn ping(&self) {
        let mut count = 0;
        for _ in 0..3 {
            self.node.wait(1 * MS).await;
            self.out.set(count);
            let (reply, _) = self.inp.wait().await.unwrap();
            count = *reply;
            println!("ping got {count} at {}", self.node.now());
        }
    }
}

#[derive(Ports)]
struct Pong {
    inp: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Pong {
    fn new(builder: &mut Builder) -> Self {
        Self {
            inp: builder.input(),
            out: builder.output(),
        }
    }

    #[reaction(inp)]
    fn pong(&self) {
        self.out.set(*self.inp.get().unwrap() + 1);
    }
}

fn main() {
    let mut app = App::new();
    let ping = app.create_node(Ping::new);
    let pong = app.create_node(Pong::new);
    app.connect(&ping.out, &pong.inp);
    app.connect(&pong.out, &ping.inp).physical();
    app.run();
}
```

</Rust>

<Python>

```console
$ python physical.py
ping got 1 at 1404437ns
ping got 2 at 2700087ns
ping got 3 at 3889625ns
```

</Python>
<Rust>

```console
$ cargo run
ping got 1 at 1133732ns
ping got 2 at 2214789ns
ping got 3 at 3285689ns
```

</Rust>

The timestamp of each reply is the time of `Ping`'s clock when the reply arrived, so it differs from one run to the next.

A delay, a maxwait and a physical connection each trade determinism against waiting. See [Consistency and Availability](../concepts/consistency-and-availability.md) for how to choose.
