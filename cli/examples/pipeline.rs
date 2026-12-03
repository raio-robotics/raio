//! A camera that sends frames to a detector until the app is stopped, for trying the `raio`
//! command: `raio graph target/debug/examples/pipeline`, or run it and `raio ps`.

use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;

#[derive(Ports)]
struct Camera {
    node: Node,
    frame: OutputPort<u64>,
}

#[node]
impl Camera {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            frame: builder.output(),
        }
    }

    #[task]
    async fn capture(&self) {
        let mut frame = 0;
        loop {
            self.node.wait(100 * MS).await;
            self.frame.set(frame);
            frame += 1;
        }
    }
}

#[derive(Ports)]
struct Detector {
    frame: InputPort<u64>,
}

#[node]
impl Detector {
    fn new(builder: &mut Builder) -> Self {
        Self {
            frame: builder.input(),
        }
    }

    #[reaction(frame)]
    fn detect(&self) {}
}

fn main() {
    let mut app = App::new();
    let camera = app.create_node(Camera::new);
    let detector = app.create_node(Detector::new);
    app.connect(&camera.frame, &detector.frame).delay(5 * MS);
    app.run();
}
