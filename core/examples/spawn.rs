use raio::app::{App, Builder, Node, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

/// Takes about 20ms on the wall clock.
fn plan_path(goal: u32) -> String {
    thread::sleep(Duration::from_millis(20));
    format!("path to goal {goal}")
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
        self.node.wait(10 * MS).await;
        // The path is for the timestamp of the call, and the node waits there for it.
        let path = self.node.spawn(async { plan_path(1) }).await;
        println!("{path} at {}", self.node.now());
        // The path is for 50ms after the call, however long the planning takes.
        let planning = self.node.spawn(async { plan_path(2) });
        let path = planning.return_after(50 * MS).await;
        println!("{path} at {}", self.node.now());
    }

    #[task]
    async fn control(&self) {
        // The node handles 40ms without the second path, which is for 60ms.
        for _ in 0..2 {
            println!("control at {}", self.node.wait(40 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
