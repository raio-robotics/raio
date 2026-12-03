# raio-ros2 (prototype)

ROS 2 topics as inputs and outputs of raio nodes, for any message type and any ROS middleware. Tested on Fast DDS, Cyclone DDS and Zenoh.

- **Inputs.** A `RosInput` subscribes with ROS 2's C client library (`rcl`) inside the node's process. It sends each message to the node's `Action` as a physical event.
  - When a message arrives, the middleware calls back from its own thread, and a task the input runs on the node takes the message. Each message wakes one sleeping thread, the node's, as in rclcpp.
  - The callback only signals; it never takes. Some middleware (rmw_zenoh) call it while holding a lock that a take needs.
  - Middleware without the callback gets a thread of the input's own instead.
- **Outputs.** A `RosOutput` publishes serialized messages from the node, at its logical time, without copying them first. Closing an output drops what is still in flight, so a node that publishes just before it stops should call `wait_for_acknowledgements` first.
- **One ROS node per process.** All inputs and outputs of a process share it.
- **Any message type.** Messages are serialized ROS bytes (CDR), and each type's support is loaded by name, so any installed message type works without generated code.
- **No copies on input.** ROS takes each message into one of 8 buffers that it reuses, and the node borrows that buffer until it drops the message (`message.bytes()`). If the node holds all 8, for example while messages queue behind a slow task, the next ones are copied until buffers come back.
- **Quality of service.** `Qos` sets depth, reliability and durability. `Qos::latched()` (reliable, transient local, depth 1) matches latched topics such as `/map` and `/robot_description`. Both ends must agree, as ROS requires.

The crate is not part of the raio workspace, because it builds only where ROS 2 is installed. It has no Python API yet, and no decoders for typed messages.

```rust
#[derive(Ports)]
struct Relay {
    node: Node,
    images: Action<RosMessage>,
}

// In a task of the node:
let output = RosOutput::open("/camera/relayed", "sensor_msgs/msg/Image", Qos::default())?;
let input = RosInput::start(&self.node, "/camera", "sensor_msgs/msg/Image", Options::default(), self.images.handle())?;
while let Some((message, _)) = self.images.wait().await {
    // message.bytes() is the CDR message; message.taken_ns is when ROS handed it over.
    output.publish(message.bytes())?;
}
```

## Build

With a ROS 2 environment sourced (`source /opt/ros/jazzy/setup.bash`) and a C compiler:

```bash
cargo build --release --examples
```

Without ROS on the host, build the image in `Dockerfile.build` once, then run `./build-in-container.sh build --release --examples`. The script mounts the host's Rust toolchain. `Dockerfile.test` adds the Cyclone DDS and Zenoh middleware for testing.

## Examples

These are the consumers measured under `benchmark/results/ros2-*`:

- `ros_trace`: one camera input.
- `ros_inputs`: a camera and an IMU input on one node.
- `ros_relay`: a ROS → Raio → ROS relay.
