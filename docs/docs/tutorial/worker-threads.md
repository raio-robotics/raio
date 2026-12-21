---
sidebar_position: 10
---

# Worker Threads

<LanguageSelector />

<Python>

A node runs all its tasks and reactions on one thread, and a task cannot await a library built on asyncio. **`raio.spawn`** runs a coroutine on a **worker thread** of the node's process, in an asyncio event loop. The coroutine runs in parallel with the node's tasks while it waits, as for the reply of a server, and while it runs code that releases Python's interpreter lock, as most numeric libraries do.

</Python>
<Rust>

A node runs all its tasks and reactions on one thread, so a long computation in one task delays the others. **`node.spawn`** runs a future on a **worker thread** of the node's process, in parallel with the node's tasks.

</Rust>

The programs of this page are [examples](../reference/examples.md) of the repository, and each command runs one from the directory of the repository:

```bash
git clone https://github.com/raio-robotics/raio
cd raio
```

## The Timestamp of a Result

<Python>

`raio.spawn(coroutine)` starts the coroutine at once and returns a `Task`, which a task awaits for the result. The result is for the timestamp of the call, or with **`return_after`** for that duration after the call. A task that awaits the result continues at exactly that timestamp, however long the work takes on the wall clock.

Below, `plan_path` takes about `20ms`. `plan` spawns it twice, both times at `10ms`: first without a `return_after`, then with a `return_after` of `50ms`. `control` waits `40ms` at a time.

</Python>
<Rust>

`node.spawn(future)` starts the future at once and returns an `ExternalTask`, which a task awaits for the result. The result is for the timestamp of the call, or with **`.return_after`** for that duration after the call. A task that awaits the result continues at exactly that timestamp, however long the work takes on the wall clock.

Below, `plan_path` takes about `20ms`. `plan` spawns two futures that call it, both at `10ms`: the first without a `return_after`, the second with a `return_after` of `50ms`. `control` waits `40ms` at a time.

</Rust>

![Diagram of spawn.py](img/spawn.svg)

<Python>

```python title="python/examples/spawn.py" {18,21}
import asyncio

import raio
from raio import MS, Node, task


async def plan_path(goal: int) -> str:
    """Takes about 20ms on the wall clock, as a call of an asyncio library may."""
    await asyncio.sleep(0.02)
    return f"path to goal {goal}"


class Controller(Node):
    @task
    async def plan(self):
        await raio.wait(10 * MS)
        # The path is for the timestamp of the call, and the node waits there for it.
        path = await raio.spawn(plan_path(1))
        print(f"{path} at {raio.now()}")
        # The path is for 50ms after the call, however long the planning takes.
        path = await raio.spawn(plan_path(2), return_after=50 * MS)
        print(f"{path} at {raio.now()}")

    @task
    async def control(self):
        # The node handles 40ms without the second path, which is for 60ms.
        for _ in range(2):
            print(f"control at {await raio.wait(40 * MS)}")


raio.run(Controller())
```

```console
$ python python/examples/spawn.py
path to goal 1 at 10ms
control at 40ms
path to goal 2 at 60ms
control at 80ms
```

</Python>
<Rust>

```rust title="core/examples/spawn.rs" {29,32-33}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 20ms on the wall clock.
fn plan_path(goal: u32) -> String {
    thread::sleep(Duration::from_millis(20));
    format!("path to goal {goal}")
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
        self.node.wait(10 * MS).await;
        // The path is for the timestamp of the call, and the node waits there for it.
        let path = self.node.spawn(async { plan_path(1) }).await;
        println!("{path} at {}", self.node.now());
        // The path is for 50ms after the call, however long the planning takes.
        let planning = self.node.spawn(async { plan_path(2) });
        let path = planning.return_after(50 * MS).await;
        println!("{path} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        // The node handles 40ms without the second path, which is for 60ms.
        for _ in 0..2 {
            println!("control at {}", self.node.wait(40 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
```

```console
$ cargo run --example spawn
path to goal 1 at 10ms
control at 40ms
path to goal 2 at 60ms
control at 80ms
```

</Rust>

The first path is for `10ms`, the timestamp of its call: the node stayed at that timestamp until it had the path, and `plan` continued there. The second path is for `60ms`, which is `50ms` after its call, in every run.

A node handles the timestamp of a result, or a later one, only once it has the result. It handles earlier timestamps without it, as `Controller` handles `40ms` above. Had the second planning taken `200ms` on the wall clock, `Controller` would have handled `60ms` only once it had the path, and `80ms` after that.

A `return_after` keeps the [microstep](../concepts/time.md#microsteps) of the call, as the delay of a connection does: a call at `(1s, 1)` with a `return_after` of `50ms` has its result at `(1050ms, 1)`. A node handles the results for one timestamp together, once it has all of them.

<Python>

The node waits for a result also when no task awaits it: `raio.spawn(coroutine)` alone holds the node at the timestamp of the call until the coroutine has ended. Work whose result no task needs is spawned with [`physical=True`](#physical-results), or with a maxwait of zero.

</Python>
<Rust>

The node waits for a result for as long as its `ExternalTask` exists, also when no task awaits it. Dropping the `ExternalTask` ends the wait.

</Rust>

## Limiting the Wait

A **maxwait** limits how long the node waits for a result, as the [maxwait of a connection](maxwait.md) limits the wait for a sender. The node handles the timestamp of the result, or a later one, once it has the result or once the wall clock has reached that timestamp plus the maxwait, whichever comes first. After that it does not wait for the result at any timestamp. Without a maxwait, the node waits without limit.

Below, the planning takes `600ms`, and its result is for `100ms` after the call, with a maxwait of `10ms`. `control` waits `100ms` at a time.

![Diagram of spawn_maxwait.py](img/spawn_maxwait.svg)

<Python>

```python title="python/examples/spawn_maxwait.py" {17}
import asyncio

import raio
from raio import MS, Node, task


async def plan_path() -> str:
    """Takes about 600ms on the wall clock."""
    await asyncio.sleep(0.6)
    return "path"


class Controller(Node):
    @task
    async def plan(self):
        # The path is for 100ms, and the node waits for it no longer than 10ms on the wall clock.
        path = await raio.spawn(plan_path(), return_after=100 * MS, maxwait=10 * MS)
        print(f"{path} at {raio.now()}")

    @task
    async def control(self):
        for _ in range(3):
            print(f"control at {await raio.wait(100 * MS)}")


raio.run(Controller())
```

```console
$ python python/examples/spawn_maxwait.py
control at 100ms
control at 200ms
control at 300ms
path at (300ms, 1)
```

</Python>
<Rust>

```rust title="core/examples/spawn_maxwait.rs" {28-29}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 600ms on the wall clock.
fn plan_path() -> String {
    thread::sleep(Duration::from_millis(600));
    "path".to_string()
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
        // The path is for 100ms, and the node waits for it no longer than 10ms on the wall clock.
        let planning = self.node.spawn(async { plan_path() });
        let path = planning.return_after(100 * MS).maxwait(10 * MS).await;
        println!("{path} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(100 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
```

```console
$ cargo run --example spawn_maxwait
control at 100ms
control at 200ms
control at 300ms
path at (300ms, 1)
```

</Rust>

`Controller` waited for the path until the wall clock reached `110ms`, which is `100ms` plus the maxwait, and then handled `100ms` without it. It handled `200ms` and `300ms` without a wait.

The output does not show the wait itself. A `control` that also prints `physical_now()` shows it, with digits that differ in every run: `control at 100ms, wall clock at 110297401ns`.

The path is a **late result**: a result is late when the node has already handled the timestamp that the result is for. A node handles a late result as it handles a [late value](maxwait.md#late-values) of a connection: one microstep after its current timestamp, here at `(300ms, 1)`. The awaiting task continues at that timestamp, and recognises a late result by a timestamp other than the one that it asked for.

The receivers of a node that went on without a result do not get a late value because of it. They wait for that node as for any sender, also while it handles the late result.

A [shutdown request](shutdown.md#shutdown-request) does not end the wait for a result: the node handles the timestamp of the result by the rule above, and then goes on to the shutdown. An app whose node waits without limit for a result that never arrives therefore shuts down only on an [interrupt](shutdown.md#interrupt), which ends the wait at once. A result that arrives after the node was interrupted or has shut down is not handled.

With a maxwait of zero and no `return_after`, the node never waits for the result. The task continues at the timestamp of the call if the result arrives while the node's tasks still run at that timestamp, and otherwise the result is late.

<Python>

A `return_after` or a `maxwait` below zero raises `ValueError`. In [fast-forward mode](../concepts/time.md#fast-forward), a maxwait has no effect on a Python node: the node waits for the result without limit.

</Python>
<Rust>

The options are given at the call, before the task awaits anything: an option that is given later panics. So does a `return_after` or a `maxwait` below zero.

</Rust>

## Physical Results

<Python>

With **`physical=True`**, the result gets the node's wall clock at its arrival as its timestamp, like [a value of an action](actions.md#physical-events), and the awaiting task continues at that timestamp. The node never waits for the result, and the result is never late. This suits a call whose duration has no bound, such as a request to a server.

</Python>
<Rust>

With **`.physical()`**, the result gets the node's wall clock at its arrival as its timestamp, like [a value of an action](actions.md#physical-events), and the awaiting task continues at that timestamp. The node never waits for the result, and the result is never late. This suits a call whose duration has no bound, such as a request to a server.

</Rust>

Below, `fetch_map` takes `250ms`, and `fetch` spawns it with a physical result. `control` waits `100ms` at a time.

![Diagram of spawn_physical.py](img/spawn_physical.svg)

<Python>

```python title="python/examples/spawn_physical.py" {17}
import asyncio

import raio
from raio import MS, Node, task


async def fetch_map() -> str:
    """Takes about 250ms on the wall clock."""
    await asyncio.sleep(0.25)
    return "map"


class Controller(Node):
    @task
    async def fetch(self):
        # The map gets the wall clock at its arrival as its timestamp: the node never waits for it.
        fetched_map = await raio.spawn(fetch_map(), physical=True)
        print(f"{fetched_map} at {raio.now()}")

    @task
    async def control(self):
        for _ in range(2):
            print(f"control at {await raio.wait(100 * MS)}")


raio.run(Controller())
```

```console
$ python python/examples/spawn_physical.py
control at 100ms
control at 200ms
map at 256205804ns
```

</Python>
<Rust>

```rust title="core/examples/spawn_physical.rs" {28}
use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 250ms on the wall clock.
fn fetch_map() -> String {
    thread::sleep(Duration::from_millis(250));
    "map".to_string()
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
    async fn fetch(&self) {
        // The map gets the wall clock at its arrival as its timestamp: the node never waits for it.
        let fetched_map = self.node.spawn(async { fetch_map() }).physical().await;
        println!("{fetched_map} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        for _ in 0..2 {
            println!("control at {}", self.node.wait(100 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
```

```console
$ cargo run --example spawn_physical
control at 100ms
control at 200ms
map at 258005755ns
```

</Rust>

`control` ran at `100ms` and at `200ms` without a wait for the map. The map has the timestamp of its arrival, a little more than `250ms`, and the digits of that timestamp differ in every run. As with an action, the receivers of the node cannot know that timestamp in advance, so a value that `fetch` sends at it can be a [late value](maxwait.md#late-values) for its receiver.

Nor can they know the timestamp of a result whose call is made at a timestamp from the wall clock, such as a call that a task makes when it gets a value of an action. The node still waits for such a result by the rules above.

<Python>

A physical spawn takes no `return_after` and no `maxwait`: a call that gives one raises `ValueError`. A task limits its own wait for a physical result with [`raio.timeout`](waiting.md#time-limits), as in `await raio.timeout(1 * S, raio.spawn(fetch_map(), physical=True))`. The coroutine runs on after the time limit. No task awaits it then, so it has to catch its own errors.

</Python>
<Rust>

A physical spawn takes no `return_after` and no `maxwait`: a call that gives one panics. A task limits its own wait for a physical result with [`select`](waiting.md#time-limits) of the `ExternalTask` and `node.wait`.

</Rust>

## What Runs on a Worker Thread

<Python>

An asyncio event loop of its own runs each spawned coroutine, on a thread other than the node's, so the coroutine can await `asyncio.sleep` and libraries built on asyncio. It cannot use the ports of the node or the functions of `raio`, which raise `RuntimeError` there: it takes what it needs as arguments and returns what it produces. It can send to an [action](actions.md) of the node, as any thread can.

The arguments and the result are not copied, so a coroutine that reads an object which a task changes in the meantime gives a result that depends on the wall clock.

The event loop ends with the coroutine, so two spawned coroutines cannot share an object that belongs to an event loop, such as the session of an HTTP library. A process has at most one worker thread for each processor of the machine: a coroutine spawned beyond that starts when a thread has finished its own.

**`raio.spawn_internal`** uses no worker thread: it starts a coroutine as [another task of the node](waiting.md#all-of-several-and-background-tasks), on the node's own thread.

### The Interpreter Lock

Python runs the code of one thread at a time, so a spawned coroutine runs in parallel with the node's tasks only while it waits, or runs code that releases the interpreter lock, as I/O and most numeric libraries do.

A computation in pure Python takes turns with the node's thread, and every task of the node lags by about `5ms` while it runs. A single call that holds the lock, such as `sum(range(10**9))`, blocks the node's thread until it returns, and a node whose thread is blocked for five seconds [counts as failed](shutdown.md#failure).

### Errors

An error in a spawned coroutine is raised in the tasks that await its `Task` at the moment of the error, and fails the node if no task awaits it then. A task that awaits the `Task` only later does not prevent the failure.

### The End of the Node

A node whose tasks have ended runs on until the coroutines that it spawned have ended. A node that shuts down or fails cancels the coroutines that still run, so that their `finally` blocks run, and a coroutine that has yet to start does not start. The node's process then waits up to one second for the coroutines to end: one that has not ended by then ends with the process, without the exit handlers of `atexit` and without the output that is still buffered in a file. The other nodes learn of a failure when the process of the failed node ends, so such a coroutine delays the shutdown of the app after a failure by that second.

</Python>
<Rust>

The future is `Send + 'static`, so it cannot hold a port or the `Node`: it takes what it needs by `move` and returns what it produces. Its result is `Send` and a `Payload` type, as the value of a port is: every type that implements serde's `Serialize` and `Deserialize` is one. The result is serialized only for a [plugin](recording.md) of the node, such as a recorder.

A `Result` is a `Payload` type only if its error is one. An error that cannot be serialized, such as `std::io::Error`, is therefore returned as its text:

```rust
let reading = self.node.spawn(async move {
    std::fs::read_to_string(path).map_err(|error| error.to_string())
});
```

The worker thread only polls the future. It provides no runtime of an async library such as Tokio: a future that needs one creates it. A process has at most one worker thread for each processor of the machine: a future spawned beyond that starts when a thread has finished its own.

A panic of the future fails the node. Dropping the `ExternalTask` does not stop the future: it runs to its end, and its result is dropped. A node whose tasks have ended finishes while a future that it spawned still runs, and that future ends with the node's process. So does a future that still runs when the node shuts down or fails.

**`node.spawn_internal`** uses no worker thread: it starts a future as [another task of the node](waiting.md#all-of-several-and-background-tasks), on the node's own thread.

</Rust>
