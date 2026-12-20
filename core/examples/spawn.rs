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
        for goal in 1..=2 {
            // The path is for 50ms after the call, however long the planning takes.
            let planning = self.node.spawn(async move { plan_path(goal) });
            let path = planning.return_after(50 * MS).await;
            println!("{path} at {}", self.node.now());
        }
    }

    #[task]
    async fn control(&self) {
        // The planning runs on a worker thread, so this task runs at each of its timestamps.
        for _ in 0..4 {
            println!("control at {}", self.node.wait(30 * MS).await);
        }
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Controller::new);
    app.run();
}
