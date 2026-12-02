use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::time::Duration;

async fn compute(input: u64) -> u64 {
    // Stands for a long computation, which would stop the ticks on the node's thread.
    std::thread::sleep(Duration::from_millis(200));
    input * 2
}

#[derive(Ports)]
struct Worker {
    node: Node,
}

#[node]
impl Worker {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn work(&self) {
        // A worker thread runs the future, and its output arrives at a physical timestamp.
        let output = self.node.spawn(compute(21)).await;
        println!("got {output} (physical: {})", self.node.is_physical());
    }

    #[task]
    async fn tick(&self) {
        for _ in 0..3 {
            println!("tick at {}", self.node.wait(10 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Worker::new);
    app.run();
}
