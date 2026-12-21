//! Record a node that spawns work, then replay it: run with `record`, then with `replay`.

use raio::app::{App, Builder, Node, Ports, node};
use raio_record::{Recorder, Replayer};
use std::thread;
use std::time::Duration;

/// Stands for a request to a server, whose reply differs in every run.
fn ask_server() -> u32 {
    println!("asking the server");
    thread::sleep(Duration::from_millis(20));
    std::process::id() % 100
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
        // A replay asks no server: the goal and its timestamp come from the recording.
        let goal = self.node.spawn(async { ask_server() }).physical().await;
        println!("goal {goal} at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    let controller = app.create_node(Controller::new);
    if std::env::args().nth(1).as_deref() == Some("record") {
        controller.plugin(Recorder::new("controller.recording"));
    } else {
        controller.plugin(Replayer::new("controller.recording"));
    }
    app.run();
}
