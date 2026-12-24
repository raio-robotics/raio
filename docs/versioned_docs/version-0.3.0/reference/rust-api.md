---
sidebar_position: 2
---

# Rust API

The crate is published as `raio-rs` and imported as `raio`. Its complete API is documented on [docs.rs](https://docs.rs/raio-rs).

```bash
cargo add raio-rs
```

```rust title="core/examples/hello.rs"
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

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
    app.run();
}
```

A node is a struct that derives `Ports`, and a function that takes a `Builder` builds it. Its `impl` block is marked `#[node]`, and the methods in it that are marked `#[task]`, `#[reaction(...)]` or `#[shutdown]` are what the node runs. `App::create_node` takes the function that builds the node, `App::connect` joins two ports, and `App::run` starts one process per node.

```console
$ cargo run --example hello
sink received "hello world"
```

## Rust and Python Side by Side

The two APIs have the same concepts under slightly different names:

| | Rust | Python |
|---|---|---|
| Wait in logical time | `node.wait(10 * MS).await` | `await raio.wait(10 * MS)` |
| Next value of an input | `input.wait().await` | `await port`, `async for value in port` |
| Value at the current timestamp | `input.get()` | `port.value` when `port.present` |
| Latest value and its timestamp | `input.latest()` | `port.value` and `port.timestamp` |
| Set an output | `out.set(value)` | `out.set(value)` |
| Declare a task | `#[task]` on an `async` method | `@task` on an `async` method |
| React to inputs | `#[reaction(a, b)]` on a method | `@reaction(a, b)` on a method |
| Wait for several things | `select` and `join!` of the `futures` crate | `raio.select`, `raio.gather`, `raio.timeout` |
| Start another task on the node's thread | `node.spawn_internal(future)` | `raio.spawn_internal(coroutine)` |
| Run on a worker thread | `node.spawn(future).return_after(d).maxwait(w).await` | `await raio.spawn(coroutine, return_after=d, maxwait=w)` |
| Run on a worker thread, with a physical result | `node.spawn(future).physical().await` | `await raio.spawn(coroutine, physical=True)` |
| Current timestamp | `node.now()` | `raio.now()` |
| Events from threads | `Action<T>` and its `handle()` | `Action[T]` and its `send` |
| Connect | `app.connect(&a.out, &b.input).delay(d)` | `raio.connect(a.out, b.inp, delay=d)` |
| Limit the wait for a sender | `app.connect(&a.out, &b.input).maxwait(d)` | `raio.connect(a.out, b.inp, maxwait=d)` |
| Limit the wait for every sender of a node | `app.create_node(B::new).maxwait(d)` | `b.maxwait(d)` |
| Connect physically | `app.connect(&a.out, &b.input).physical()` | `raio.connect(a.out, b.inp, physical=True)` |
| Shut the app down | `node.request_shutdown()` | `raio.request_shutdown()` |
| Shut the app down at a later timestamp | `node.request_shutdown_after(d)` | `raio.request_shutdown_after(d)` |
| Run at shutdown | `#[shutdown]` on a method | `def shutdown(self)` |
| Draw the app | `app.diagram("app.svg")` | `raio.diagram("app.svg", a, b)` |
| Add a plugin to a node | `node.plugin(plugin)` on what `create_node` returns | `node.plugin(plugin)` |
| Write a plugin | `impl Plugin for MyPlugin` | `class MyPlugin(raio.Plugin)` |
| Record a node | `node.plugin(Recorder::new(path))` | `node.plugin(Recorder(path))` |
| Replay a node | `node.plugin(Replayer::new(path))` | `node.plugin(Replayer(path))` |
| Show the lag of a node | `node.plugin(Telemetry::new())` | `node.plugin(Telemetry())` |
| Use a viewer on another machine | `node.plugin(Telemetry::new().viewer(address))` | `node.plugin(Telemetry(viewer=address))` |

## Differences from Python

Port values are serialized with bincode by default, where Python uses pickle. A port that reaches a Python node takes `MessagePackSerializer`; see [Rust and Python in One App](../tutorial/rust-and-python.md).

A Rust task may await a future that Raio does not provide, such as one of another runtime. Its result arrives as a physical event, like a value sent to an action.

`node.spawn` returns an `ExternalTask<T>`, a future of the result, and dropping it ends the node's wait for the result. Its options are given at the call, before the task awaits anything. The spawned future is `Send + 'static`, its result is `Send` and a `Payload` type, and the worker thread only polls the future, with no runtime of an async library. A panic of the future fails the node, where Python raises the error of a spawned coroutine in the tasks that await its `Task` at that moment. A future that still runs when the node ends is not cancelled as a coroutine in Python is: it ends with the process. `node.spawn_internal` returns nothing, where Python returns a `Task`. See [Worker Threads](../tutorial/worker-threads.md).

The value of an action and the result of a spawned future are `Payload` types, as the values of ports are: a type that implements serde's `Serialize` and `Deserialize`, or one that implements `Payload` to name its own default serializer. They are serialized only for a plugin of the node.

The Rust `App` has no fast-forward mode. A node runs in fast-forward mode when the function that builds it calls `builder.execution_mode(ExecutionMode::FastForward)`.

## Plugins

A plugin implements `raio::plugin::Plugin`, whose methods are the hooks: `on_start`, `on_input`, `on_action`, `on_close`, `on_advance`, `on_foreign_wake`, `on_result`, `on_shutdown` and `on_end`. Each has an empty default, so a plugin implements the hooks that it uses. Python has every hook but `on_foreign_wake`, since a task of a Python node awaits no future of another runtime. `on_start` gets a `PluginNode`: its `ports` are a `PluginPort` for each port and action, and its `supply_events` takes the `Event`s of a plugin that supplies them. Its `name`, `node_id`, `coordinator_endpoint` and `is_fast_forward` identify the node and its run. See [Plugins](../developer/plugins.md).

`Recorder` and `Replayer` are in the crate `raio-record-rs`, imported as `raio_record`. See [Recording and Replay](../tutorial/recording.md).

`Telemetry` is in the crate `raio-telemetry-rs`, imported as `raio_telemetry`. `raio_telemetry::DEFAULT_VIEWER_ADDRESS` is the address of the viewer that `Telemetry::new()` sends to, `127.0.0.1:9876`. See [Telemetry](../tutorial/telemetry.md).

The version of the crate is `raio::VERSION`.
