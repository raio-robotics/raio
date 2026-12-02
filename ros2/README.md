# raio-ros2 (prototype)

ROS 2 topics as inputs of raio nodes. A `RosInput` subscribes with ROS 2's C client library (`rcl`) inside the node's process and sends each message to the node's `Action` as a physical event. The middleware calls back from its own thread when a message arrives, and a task of the input's own on the node takes the message, so each message wakes one sleeping thread (the node's), as in rclcpp. The callback only signals: some middleware (rmw_zenoh) hold a lock while calling it that a take needs. Middleware without the callback gets a thread of the input's own instead. All inputs of a process share one ROS node. Messages are serialized ROS bytes (CDR), and the type support is loaded by name, so any installed message type works without generated code.

Messages are not copied: ROS takes each one into one of 8 buffers that it reuses, and the node borrows that buffer until it drops the message (`message.bytes()`). If the node holds all 8, for example while messages queue behind a slow task, the next ones are copied until buffers come back.

This is P0 of the bridge design (inbound, Rust). It is not part of the raio workspace, because it builds only where ROS 2 is installed.

```rust
let input = RosInput::start(&self.node, "/camera", "sensor_msgs/msg/Image", Options::default(), self.images.handle())?;
while let Some((message, _)) = self.images.wait().await {
    // message.bytes() is the CDR message; message.taken_ns is when ROS handed it over.
}
```

## Build

With a ROS 2 environment sourced (`source /opt/ros/jazzy/setup.bash`) and a C compiler:

```bash
cargo build --release --example ros_trace
```

Without ROS on the host, build the image in `Dockerfile.build` once, then run `./build-in-container.sh build --release`. The script mounts the host's Rust toolchain.

`examples/ros_trace.rs` is the consumer measured in `benchmark/results/ros2-p0-20261201`.
