use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 250ms on the wall clock.
fn fetch_map() -> String {
    thread::sleep(Duration::from_millis(250));
    "map".to_string()
}

#[derive(Ports)]
struct Controller {
    node: Node,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn fetch(&self) {
        // The map gets the wall clock at its arrival as its timestamp: the node never waits for it.
        let fetched_map = self.node.spawn(async { fetch_map() }).physical().await;
        println!("{fetched_map} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        for _ in 0..2 {
            println!("control at {}", self.node.wait(100 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
