use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::time::Duration;

async fn compute(input: u64) -> u64 {
    std::thread::sleep(Duration::from_millis(5));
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
        let output = self.node.spawn_logical(compute(21), 25 * MS).await;
        let (now, physical) = (self.node.now(), self.node.is_physical());
        println!("got {output} at {now} (physical: {physical})");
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
