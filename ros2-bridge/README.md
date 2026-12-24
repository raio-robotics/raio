# raio-ros2 (prototype)

ROS 2 topics as inputs and outputs of raio nodes, for any message type and any ROS middleware. Tested on Fast DDS, Cyclone DDS and Zenoh.

- **Inputs.** A `RosInput` subscribes with ROS 2's C client library (`rcl`) inside the node's process. It sends each message to the node's `Action` as a physical event.
  - When a message arrives, the middleware calls back from its own thread, and a task the input runs on the node takes the message. Each message wakes one sleeping thread, the node's.
  - The callback only signals; it never takes. Some middleware (rmw_zenoh) call it while holding a lock that a take needs.
  - Middleware without the callback gets a thread of the input's own instead.
- **Outputs.** A `RosOutput` publishes serialized messages from the node, at its logical time, without copying them first. Closing an output drops what is still in flight, so a node that publishes just before it stops should call `wait_for_acknowledgements` first. It returns an error on rmw_zenoh_cpp, which in Jazzy reports success without waiting.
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
let input = RosInput::start(&self.node, "/camera", "sensor_msgs/msg/Image", RosInputOptions::default(), self.images.handle())?;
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

## Checks

The workspace CI has no ROS, so the `ROS 2 bridge` workflow (`.github/workflows/ros2-bridge.yml`) checks this crate in the `ros:jazzy-ros-core` image. It runs when this crate, `core/` or the workspace manifest changes. It checks formatting and Clippy and builds the examples. Then `tests/roundtrip.py` relays 30 images ROS → raio → ROS on Fast DDS, Cyclone DDS and Zenoh. A run fails unless every image comes back intact and in order, lent rather than copied, and, on Fast DDS and Cyclone DDS, acknowledged. On Zenoh, which cannot report acknowledgements, the run checks that the node is told so. To run the same check locally, build the examples (`./build-in-container.sh build --examples`), then run it in the test image:

```bash
docker run --rm -e RMW_IMPLEMENTATION=rmw_zenoh_cpp -v "$PWD:/b" raio-ros2-test:jazzy \
    bash -c 'source /opt/ros/jazzy/setup.bash && python3 /b/tests/roundtrip.py /b/target/debug/examples/ros_relay'
```

## Large messages on Cyclone DDS

Cyclone DDS needs larger socket receive buffers for messages of a few megabytes, such as 1080p images. With default settings, it dropped some 6 MB images on their way to an ordinary rclcpp subscriber in our tests. Every process that receives such a topic needs the buffers, not only the raio node, so this belongs to the deployment rather than to the bridge.

1. Raise the kernel's limit, which caps every process's buffer (about 208 KiB by default on Ubuntu). This needs root, on the host: a container cannot raise it.

   ```bash
   sudo sysctl -w net.core.rmem_max=2147483647
   ```

2. Ask Cyclone for larger buffers in a configuration file, and name it in `CYCLONEDDS_URI` for every process, raio nodes included, since they read it like any ROS node:

   ```xml
   <CycloneDDS>
     <Domain Id="any">
       <Internal>
         <SocketReceiveBufferSize min="10MB"/>
       </Internal>
     </Domain>
   </CycloneDDS>
   ```

   ```bash
   export CYCLONEDDS_URI=file:///absolute/path/to/cyclonedds.xml
   ```

Do step 1 first. If the limit stays below `min`, Cyclone does not start: creating the node fails with "failed to increase socket receive buffer size". Autoware's [DDS settings](https://docs.autoware.org/main/installation/additional-settings-for-developers/network-configuration/dds-settings/) give the same values, along with IP fragmentation settings for multi-machine setups.

## Examples

The [ROS 2 tutorial](https://raio-robotics.com/docs/next/tutorial/ros2) walks through them.

- [`ros_subscribe`](examples/ros_subscribe.rs): a node prints each image that ROS publishes on `/camera/image`.
- [`ros_forward`](examples/ros_forward.rs): a node forwards each image from `/camera/image` to `/camera/forwarded`, unchanged.

Run one from this directory, with a ROS 2 environment sourced:

```bash
cargo run --example ros_subscribe
```

## Test and benchmark programs

The programs in `tools/` check and measure the bridge, configured by environment variables. They build with the examples.

- `ros_relay`: the ROS → raio → ROS relay that `tests/roundtrip.py` runs.
- `ros_trace`: one camera input, traced per message.
- `ros_inputs`: a camera and an IMU input on one node, traced per message.
