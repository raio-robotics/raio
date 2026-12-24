---
sidebar_position: 1
---

# Architecture

See [CONTRIBUTING.md](https://github.com/raio-robotics/raio/blob/main/CONTRIBUTING.md) for how to build and test.

## Processes

An app is one process per node, plus the **launcher**: the process that called `run`. The **coordinator** runs inside the launcher. Each has an id: the coordinator is 0, and the nodes are numbered from 1 in the order in which the program gives them to the app.

A node talks to the coordinator to start up, to report that it is alive, and to shut down. Port values do not pass through the coordinator: nodes send them straight to each other over TCP.

:::note

Each node listens on `127.0.0.1`, so the nodes of an app currently run on one machine.

:::

## Crates

The repository has two Cargo workspaces. Raio's own has five crates. `raio-rs`, in `core`, is the runtime and the Rust API. `raio-macros`, in `core/macros`, holds the `Ports` derive macro and the `#[node]` attribute, which Rust requires to be in a crate of their own. `raio-py`, in `python`, is the Python binding. `raio-record-rs`, in `record`, and `raio-record-py`, in `record/python`, are the [plugin](plugins.md) that records and replays a node, for Rust and for Python. The plugin depends on Raio, and Raio does not depend on it.

`raio-telemetry-rs`, in `telemetry`, and `raio-telemetry-py`, in `telemetry/python`, are the plugin that shows the lag of a node in the Rerun viewer. They alone depend on Rerun, which brings about 400 crates with it. They are therefore a workspace of their own, with `telemetry/Cargo.lock`: the lock file, the build and the tests of Raio's workspace do not contain Rerun, and `cargo` commands at the root of the repository do not see the two crates.

## Modules of the Core

The core is divided into these modules:

| Module | What it does |
|---|---|
| `app` | What a node program is written with: `App`, ports, actions, reactions, connections. |
| `node` | The scheduler that orders the events of one node by timestamp. |
| `coordinator` | The graph of an app; wires its nodes at startup and shuts them down. |
| `transport` | Carries bytes between processes. |
| `serializer` | Converts port values to and from bytes: bincode and MessagePack. |
| `messages` | Everything that crosses a process boundary. |
| `runtime` | The single-threaded executor under each node. |
| `driver` | The executor's I/O and timers. |
| `worker_threads` | The threads of a process that run spawned futures. |
| `plugin` | The hooks at which a plugin observes or supplies the events of a node. |
| `diagram` | Draws an app. |

## One Thread per Node

A node runs all of its tasks on a single-threaded executor of its own, so the tasks of a node never run in parallel and need no locks.

A future that a task hands to `node.spawn` runs on a worker thread of the process instead. A worker thread runs one future from its start to its end, a new one starts only if none is idle, and a process has at most one for each processor. The worker thread only polls the future. The result returns to the node's thread as the one value of an input channel of its own, so the scheduler waits for a result, and handles a late one, by the rules of a connection, with the two differences that [Lifecycle](lifecycle.md#execution) names.

The executor and the scheduler work together. Each waker says whether its task resumes at the node's current timestamp or at a new physical timestamp, and the scheduler applies that when it decides which timestamp the node handles next.
