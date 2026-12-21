//! Show the lag of two nodes in the Rerun viewer: start the viewer with `rerun`, then run the
//! example. It reads the address of a viewer on another machine from the environment variable
//! `EXAMPLE_VIEWER`.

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
    let telemetry = || match std::env::var("EXAMPLE_VIEWER") {
        Ok(viewer_address) => Telemetry::new().viewer(viewer_address),
        Err(_) => Telemetry::new(),
    };
    let mut app = App::new();
    let camera = app.create_node(Camera::new);
    let detector = app.create_node(Detector::new);
    app.connect(&camera.out, &detector.frame);
    camera.plugin(telemetry());
    detector.plugin(telemetry());
    app.run();
}
