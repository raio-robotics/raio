//! A plugin that counts the bytes that arrive on each input port of its node.

use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::plugin::{Plugin, PluginNode};
use raio::time::{MS, Time};

#[derive(Default)]
struct ByteCounter {
    port_names: Vec<String>,
    /// The number of bytes that arrived on each port.
    byte_counts: Vec<usize>,
}

impl Plugin for ByteCounter {
    fn on_start(&mut self, node: &mut PluginNode) {
        self.port_names = node.ports.iter().map(|port| port.name.clone()).collect();
        self.byte_counts = vec![0; node.ports.len()];
    }

    fn on_input(&mut self, port: usize, _timestamp: Time, _value_timestamp: Time, value: &[u8]) {
        self.byte_counts[port] += value.len();
    }

    fn on_end(&mut self) {
        for (name, byte_count) in self.port_names.iter().zip(&self.byte_counts) {
            println!("{name} got {byte_count} bytes");
        }
    }
}

#[derive(Ports)]
struct Producer {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Producer {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn start(&self) {
        for greeting in ["hello", "hello world"] {
            self.node.wait(1 * MS).await;
            self.out.set(greeting.to_string());
        }
    }
}

#[derive(Ports)]
struct Sink {
    input: InputPort<String>,
}

#[node]
impl Sink {
    fn new(builder: &mut Builder) -> Self {
        Self {
            input: builder.input(),
        }
    }

    #[task]
    async fn start(&self) {
        while let Some((value, _)) = self.input.wait().await {
            println!("sink received {:?}", *value);
        }
    }
}

fn main() {
    let mut app = App::new();
    let producer = app.create_node(Producer::new);
    let sink = app.create_node(Sink::new);
    app.connect(&producer.out, &sink.input);
    sink.plugin(ByteCounter::default());
    app.run();
}
