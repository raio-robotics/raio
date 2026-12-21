use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
    out: OutputPort<String>,
    busy: Duration,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder, busy: Duration) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
            busy,
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        thread::sleep(self.busy);
        self.out.set("plan".to_string());
    }
}

#[derive(Ports)]
struct Controller {
    node: Node,
    fast: InputPort<String>,
    slow: InputPort<String>,
}

#[node]
impl Controller {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            fast: builder.input(),
            slow: builder.input(),
        }
    }

    #[task]
    async fn control(&self) {
        for _ in 0..3 {
            println!("control at {}", self.node.wait(1 * MS).await);
        }
    }

    #[reaction(fast)]
    fn show_fast(&self) {
        self.show("fast", &self.fast);
    }

    #[reaction(slow)]
    fn show_slow(&self) {
        self.show("slow", &self.slow);
    }

    fn show(&self, name: &str, input: &InputPort<String>) {
        let (plan, timestamp) = input.latest().unwrap();
        // A value is late when its timestamp is earlier than the current one.
        let lateness = match timestamp < self.node.now() {
            true => "late",
            false => "on time",
        };
        println!("received {name} {} of {timestamp}, {lateness}", *plan);
    }
}

fn main() {
    let mut app = App::new();
    let fast = app.create_node(|builder| Planner::new(builder, Duration::ZERO));
    // The slow planner is busy for much longer than the maxwait of the controller.
    let slow = app.create_node(|builder| Planner::new(builder, Duration::from_millis(400)));
    // The controller waits for each of its planners no longer than 100ms on the wall clock.
    let controller = app.create_node(Controller::new).maxwait(100 * MS);
    app.connect(&fast.out, &controller.fast);
    app.connect(&slow.out, &controller.slow);
    app.run();
}
