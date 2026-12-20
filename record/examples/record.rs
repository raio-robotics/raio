//! Record a node, then replay it: run the example with the argument `record`, then with `replay`.

use raio::app::{Action, App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio_record::{Recorder, Replayer};
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Sensor {
    samples: Action<u32>,
    out: OutputPort<u32>,
}

#[node]
impl Sensor {
    fn new(builder: &mut Builder) -> Self {
        Self {
            samples: builder.action(),
            out: builder.output(),
        }
    }

    #[task]
    async fn forward(&self) {
        let handle = self.samples.handle();
        thread::spawn(move || {
            for sample in 1..=3 {
                thread::sleep(Duration::from_millis(10));
                handle.send(sample);
            }
        });
        // Each sample gets the wall clock at its arrival as its timestamp.
        while let Some((sample, _)) = self.samples.wait().await {
            self.out.set(*sample);
        }
    }
}

#[derive(Ports)]
struct Monitor {
    node: Node,
    input: InputPort<u32>,
}

#[node]
impl Monitor {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            input: builder.input(),
        }
    }

    #[task]
    async fn show(&self) {
        while let Some((sample, timestamp)) = self.input.wait().await {
            println!("sample {} at {timestamp}", *sample);
        }
        println!("the sensor stopped at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    let sensor = app.create_node(Sensor::new);
    let monitor = app.create_node(Monitor::new);
    app.connect(&sensor.out, &monitor.input);
    if std::env::args().nth(1).as_deref() == Some("record") {
        monitor.plugin(Recorder::new("monitor.recording"));
    } else {
        monitor.plugin(Replayer::new("monitor.recording"));
    }
    app.run();
}
