use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 600ms on the wall clock.
fn plan_path() -> String {
    thread::sleep(Duration::from_millis(600));
    "path".to_string()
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
    async fn plan(&self) {
        // The path is for 100ms, and the node waits for it no longer than 10ms on the wall clock.
        let planning = self.node.spawn(async { plan_path() });
        let path = planning.return_after(100 * MS).maxwait(10 * MS).await;
        println!("{path} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(100 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
