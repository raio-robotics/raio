---
sidebar_position: 15
---

# ROS 2

The crate **`raio-ros2`** connects raio nodes to [ROS 2](https://docs.ros.org/en/jazzy/) topics. A **`RosInput`** subscribes to a topic and sends each message to an [action](actions.md) of a node. A **`RosOutput`** publishes messages from a
node. Messages stay in the form in which ROS sends them, serialized as CDR, so any installed message type works without generated code.

The crate is a prototype. It has a Rust API only, it is not on crates.io, and it builds only where ROS 2 is installed. Its examples are in the repository, and each command of this page runs from the crate's directory, with a ROS 2
environment sourced:

```bash
git clone https://github.com/raio-robotics/raio
cd raio/ros2-bridge
source /opt/ros/jazzy/setup.bash
```

## Receiving a Topic

**`RosInput::start(&node, topic, message_type, options, action.handle())`** subscribes to `topic` and sends each message to the action as a [physical event](actions.md): the message has the time of the wall clock at its arrival as its
timestamp. The input stops when it is dropped, so the task keeps it in a variable until it no longer needs the topic. If taking a message fails, the input drops its handle, which closes an action that has no other producer and ends the
loop; **`camera.stop()`** then returns the error.

Below, `Viewer` prints the size of each image that a camera publishes on `/camera/image`.

![Diagram of ros_subscribe.rs](img/ros_subscribe.svg)

```rust title="ros2-bridge/examples/ros_subscribe.rs" {24-33,36}
//! Print each image that a ROS 2 camera publishes, from inside a raio node.

use raio::app::{Action, App, Builder, Node, Ports, node};
use raio_ros2::{RosInput, RosInputOptions, RosMessage};

#[derive(Ports)]
struct Viewer {
    node: Node,
    images: Action<RosMessage>,
}

#[node]
impl Viewer {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            images: builder.action(),
        }
    }

    #[task]
    async fn view(&self) {
        // Every message on /camera/image becomes a value of the `images` action.
        let camera = RosInput::start(
            &self.node,
            "/camera/image",
            "sensor_msgs/msg/Image",
            RosInputOptions::default(),
            self.images.handle(),
        )
        .unwrap();
        while let Some((image, time)) = self.images.wait().await {
            println!("received {} bytes at {time}", image.bytes().len());
        }
        // The loop ends when the input closes the action, as it does on an error.
        camera.stop().unwrap();
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Viewer::new);
    app.run();
}
```

The example runs until Ctrl-C. In another terminal, publish three images at 10 Hz:

```console
$ ros2 topic pub --times 3 --rate 10 /camera/image sensor_msgs/msg/Image "{width: 2, height: 2, encoding: mono8, step: 2, data: [10, 20, 30, 40]}"
```

```console
$ cargo run --example ros_subscribe
received 52 bytes at 3503995579ns
received 52 bytes at 3605075475ns
received 52 bytes at 3704982820ns
```

Each image arrives about `100ms` after the one before. `image.bytes()` is the whole serialized message, header included, which is why a 2×2 image has 52 bytes. The node borrows these bytes from ROS without copying them, and gives the buffer
back when it drops the message.

## Publishing to a Topic

**`RosOutput::open(topic, message_type, qos)`** creates a publisher, and **`output.publish(bytes)`** publishes one serialized message, at the node's current timestamp.

Below, `Forwarder` publishes each image from `/camera/image` to `/camera/forwarded`, unchanged.

![Diagram of ros_forward.rs](img/ros_forward.svg)

```rust title="ros2-bridge/examples/ros_forward.rs" {24,34-35,38}
//! Forward every image from one ROS 2 topic to another through a raio node.

use raio::app::{Action, App, Builder, Node, Ports, node};
use raio_ros2::{Qos, RosInput, RosInputOptions, RosMessage, RosOutput};

#[derive(Ports)]
struct Forwarder {
    node: Node,
    images: Action<RosMessage>,
}

#[node]
impl Forwarder {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            images: builder.action(),
        }
    }

    #[task]
    async fn forward(&self) {
        let image_type = "sensor_msgs/msg/Image";
        let output = RosOutput::open("/camera/forwarded", image_type, Qos::default()).unwrap();
        let camera = RosInput::start(
            &self.node,
            "/camera/image",
            image_type,
            RosInputOptions::default(),
            self.images.handle(),
        )
        .unwrap();
        // Each image arrives as the publisher's bytes and goes out unchanged.
        while let Some((image, _)) = self.images.wait().await {
            output.publish(image.bytes()).unwrap();
        }
        // The loop ends when the input closes the action, as it does on an error.
        camera.stop().unwrap();
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Forwarder::new);
    app.run();
}
```

Run it, publish the three images as above, and read `/camera/forwarded` in a third terminal:

```console
$ ros2 topic echo /camera/forwarded sensor_msgs/msg/Image --field data
array('B', [10, 20, 30, 40])
---
array('B', [10, 20, 30, 40])
---
array('B', [10, 20, 30, 40])
---
```

Closing an output drops the messages that are still on their way to subscribers. A node that publishes just before it stops calls `output.wait_for_acknowledgements(timeout)` first.

## Quality of Service

`RosInputOptions` and `RosOutput::open` take a **`Qos`**, with ROS's defaults unless set. `Qos::latched()` matches topics that keep their last message for subscribers that join later, such as `/map` and `/robot_description`. Both ends of a
topic must agree, as ROS requires.

The crate's [README](https://github.com/raio-robotics/raio/tree/main/ros2-bridge) explains how the bridge works, the middleware it was tested with, and settings for large messages on Cyclone DDS.
