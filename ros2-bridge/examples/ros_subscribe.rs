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
