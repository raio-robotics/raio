//! Show the lag of two nodes in the Rerun viewer: start the viewer with `rerun`, then run the
//! example. It takes the address of a viewer on another machine as its argument.

use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use raio_telemetry::Telemetry;
use std::thread;
use std::time::Duration;

/// Sends a frame every 10 milliseconds, for 2.2 seconds.
#[derive(Ports)]
struct Camera {
    node: Node,
    out: OutputPort<u32>,
}

#[node]
impl Camera {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn capture(&self) {
        for frame in 1..=220 {
            self.node.wait(10 * MS).await;
            self.out.set(frame);
        }
    }
}

/// Handles each frame when it arrives. Every fiftieth frame takes 35 milliseconds of work.
#[derive(Ports)]
struct Detector {
    node: Node,
    frame: InputPort<u32>,
}

#[node]
impl Detector {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            frame: builder.input(),
        }
    }

    #[reaction(frame)]
    fn detect(&self) {
        let frame = *self.frame.get().unwrap();
        if frame % 50 == 0 {
            // The frames that arrive during the work wait, so the detector is behind.
            thread::sleep(Duration::from_millis(35));
            println!("frame {frame} at {} took long", self.node.now());
        }
    }
}

fn main() {
    // The launcher starts this program again for each node, with flags of its own after the
    // arguments: without an address, the first argument of a node's process is such a flag.
    let viewer_address = std::env::args().nth(1);
    let viewer_address = viewer_address.filter(|argument| !argument.starts_with("--"));
    let telemetry = || match &viewer_address {
        Some(viewer_address) => Telemetry::new().viewer(viewer_address),
        None => Telemetry::new(),
    };
    let mut app = App::new();
    let camera = app.create_node(Camera::new);
    let detector = app.create_node(Detector::new);
    app.connect(&camera.out, &detector.frame);
    camera.plugin(telemetry());
    detector.plugin(telemetry());
    app.run();
}
