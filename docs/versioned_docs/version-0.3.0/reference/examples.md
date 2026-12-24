---
sidebar_position: 3
---

# Examples

The repository has an example program for every feature of Raio, in both languages. Most Python examples have a Rust example of the same name that does the same thing.

## Python

Run one with `python python/examples/<name>.py` from the repository.

| Example | Shows |
|---|---|
| [`hello.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/hello.py) | Two nodes and one connection. |
| [`timer.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/timer.py) | A timer made of `raio.wait` in a loop. |
| [`ticker.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/ticker.py) | A node with settings, used by other examples. |
| [`reaction.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/reaction.py) | One reaction triggered by two ports. |
| [`select_first.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/select_first.py) | A task that waits for the first of two ports. |
| [`sync.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/sync.py) | Pairing the values of two ports that share a timestamp. |
| [`join.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/join.py) | Two tasks of one node at different rates. |
| [`same_timestamp.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/same_timestamp.py) | A node that receives values and also sends one of its own. |
| [`action.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/action.py) | Keyboard input from a thread, through an action. |
| [`ping_pong.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/ping_pong.py) | A loop of connections with a delay. |
| [`maxwait.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/maxwait.py) | A receiver that goes on without a slow sender, and the late values that follow. |
| [`maxwait_node.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/maxwait_node.py) | A node whose maxwait limits the wait for each of its senders. |
| [`spawn.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/spawn.py) | A coroutine on a worker thread, whose result has a set timestamp. |
| [`spawn_maxwait.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/spawn_maxwait.py) | A node that goes on without the result of a slow coroutine, and the late result that follows. |
| [`spawn_physical.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/spawn_physical.py) | A result with the wall clock at its arrival as its timestamp. |
| [`physical.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/physical.py) | A loop closed by a physical connection. |
| [`serializer.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/serializer.py) | A connection with its own serializer. |
| [`shutdown.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/shutdown.py) | Shutting down every node at one timestamp. |
| [`late_shutdown.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/late_shutdown.py) | A shutdown that is later than requested, and its warning. |
| [`interrupt.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/interrupt.py) | Shutdown methods that run on Ctrl-C. |
| [`scale.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/scale.py) | The Python declaration of a Rust node. |
| [`mixed.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/mixed.py) | A Rust node between two Python nodes. |
| [`plugin.py`](https://github.com/raio-robotics/raio/blob/main/python/examples/plugin.py) | A plugin that counts the bytes that arrive at a node. |

The examples of `raio_record` are in the directory of that package. Run one with `python record/python/examples/<name>.py record`, then with `replay` in place of `record`.

| Example | Shows |
|---|---|
| [`record.py`](https://github.com/raio-robotics/raio/blob/main/record/python/examples/record.py) | Recording a node, and replaying it. |
| [`record_spawn.py`](https://github.com/raio-robotics/raio/blob/main/record/python/examples/record_spawn.py) | Replaying a node that spawns work, without running the work again. |

The example of `raio_telemetry` is in the directory of that package. Start the Rerun viewer with `rerun`, then run the example with `python telemetry/python/examples/telemetry.py`.

| Example | Shows |
|---|---|
| [`telemetry.py`](https://github.com/raio-robotics/raio/blob/main/telemetry/python/examples/telemetry.py) | The lag of two nodes as a live plot in the Rerun viewer. |

## Rust

Run one with `cargo run --example <name>`.

| Example | Shows |
|---|---|
| [`hello.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/hello.rs) | Two nodes and one connection. |
| [`timer.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/timer.rs) | A timer made of `node.wait` in a loop. |
| [`reaction.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/reaction.rs) | One reaction triggered by two ports. |
| [`reaction_order.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/reaction_order.rs) | Reactions run in the order in which they are declared. |
| [`select.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/select.rs) | A task that waits for the first of two ports. |
| [`sync.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/sync.rs) | Pairing the values of two ports that share a timestamp. |
| [`join.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/join.rs) | Two tasks of one node at different rates. |
| [`same_timestamp.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/same_timestamp.rs) | A node that receives values and also sends one of its own. |
| [`fanout.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/fanout.rs) | One output that feeds two inputs, one of them with a delay. |
| [`action.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/action.rs) | Input from a thread, through an action. |
| [`foreign.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/foreign.rs) | Awaiting a future of another runtime. |
| [`ping_pong.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/ping_pong.rs) | A loop of connections with a delay. |
| [`maxwait.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/maxwait.rs) | A receiver that goes on without a slow sender, and the late values that follow. |
| [`maxwait_node.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/maxwait_node.rs) | A node whose maxwait limits the wait for each of its senders. |
| [`spawn.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/spawn.rs) | A computation on a worker thread, whose result has a set timestamp. |
| [`spawn_maxwait.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/spawn_maxwait.rs) | A node that goes on without the result of a slow computation, and the late result that follows. |
| [`spawn_physical.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/spawn_physical.rs) | A result with the wall clock at its arrival as its timestamp. |
| [`physical.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/physical.rs) | A loop closed by a physical connection. |
| [`serializer.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/serializer.rs) | A connection with its own serializer. |
| [`shutdown.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/shutdown.rs) | Shutting down every node at one timestamp. |
| [`late_shutdown.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/late_shutdown.rs) | A shutdown that is later than requested, and its warning. |
| [`interrupt.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/interrupt.rs) | Shutdown functions that run on Ctrl-C. |
| [`failure.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/failure.rs) | A node that fails, and the app shutting down around it. |
| [`silent.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/silent.rs) | A node that blocks its thread and misses its heartbeats. |
| [`diagram.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/diagram.rs) | Drawing an app to an SVG file. |
| [`node.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/node.rs) | A program that runs a single node of an app. |
| [`scale.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/scale.rs) | A node for a mixed Rust and Python app. |
| [`plugin.rs`](https://github.com/raio-robotics/raio/blob/main/core/examples/plugin.rs) | A plugin that counts the bytes that arrive at a node. |

The examples of `raio_record` are in the crate `raio-record-rs`. Run one with `cargo run -p raio-record-rs --example <name> -- record`, then with `replay` in place of `record`.

| Example | Shows |
|---|---|
| [`record.rs`](https://github.com/raio-robotics/raio/blob/main/record/examples/record.rs) | Recording a node, and replaying it. |
| [`record_spawn.rs`](https://github.com/raio-robotics/raio/blob/main/record/examples/record_spawn.rs) | Replaying a node that spawns work, without running the work again. |

The example of `raio_telemetry` is in the crate `raio-telemetry-rs`. Start the Rerun viewer with `rerun`, then run the example with `cargo run --manifest-path telemetry/Cargo.toml --example telemetry`: the crate is in a Cargo workspace of its own.

| Example | Shows |
|---|---|
| [`telemetry.rs`](https://github.com/raio-robotics/raio/blob/main/telemetry/examples/telemetry.rs) | The lag of two nodes as a live plot in the Rerun viewer. |

The examples of the ROS 2 bridge are in the crate `raio-ros2`, which builds only where ROS 2 is installed. Run one with `cargo run --example <name>` from the directory `ros2-bridge`, with a ROS 2 environment sourced.

| Example | Shows |
|---|---|
| [`ros_subscribe.rs`](https://github.com/raio-robotics/raio/blob/main/ros2-bridge/examples/ros_subscribe.rs) | A node that prints each image that ROS publishes on a topic. |
| [`ros_forward.rs`](https://github.com/raio-robotics/raio/blob/main/ros2-bridge/examples/ros_forward.rs) | A node that forwards each image from one ROS topic to another. |
