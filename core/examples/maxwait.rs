use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
    out: OutputPort<String>,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        // The planner is busy for much longer than the maxwait of its connection.
        thread::sleep(Duration::from_millis(400));
        self.out.set("plan 1".to_string());
        self.node.wait(1 * MS).await;
        self.out.set("plan 2".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    input: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            input: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(1 * MS).await);
        }
    }

    #[reaction(input)]
    fn show(&self) {
        let (plan, timestamp) = self.input.latest().unwrap();
        // A value is late when its timestamp is earlier than the current one.
        let lateness = match timestamp < self.node.now() {
            true => "late",
            false => "on time",
        };
        let now = self.node.now();
        println!("received {} of {timestamp} at {now}, {lateness}", *plan);
    }
}

fn main() {
    let mut app = App::new();
    let planner = app.create_node(Planner::new);
    let controller = app.create_node(Controller::new);
    // The controller waits for the planner no longer than 10ms on the wall clock.
    app.connect(&planner.out, &controller.input)
        .maxwait(10 * MS);
    app.run();
}
