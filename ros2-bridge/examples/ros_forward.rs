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
