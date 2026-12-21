use raio::app::{App, Builder, Node, Ports, node};
use raio::time::{MS, S};
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Planner {
    node: Node,
}

#[node]
impl Planner {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn plan(&self) {
        self.node.wait(1 * MS).await;
        // The planner works at 1ms for 300 ms, and is that far behind its wall clock.
        thread::sleep(Duration::from_millis(300));
        // It asks for a shutdown at 21ms, which the clock has passed by then.
        self.node.request_shutdown_after(20 * MS);
    }

    #[shutdown]
    fn shutdown(&self) {
        println!("planner shut down at {}", self.node.now());
    }
}

#[derive(Ports)]
struct Clock {
    node: Node,
}

#[node]
impl Clock {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
        }
    }

    #[task]
    async fn tick(&self) {
        self.node.wait(50 * MS).await;
        loop {
            println!("tick at {}", self.node.now());
            self.node.wait(1 * S).await;
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        println!("clock shut down at {}", self.node.now());
    }
}

fn main() {
    let mut app = App::new();
    app.create_node(Planner::new);
    app.create_node(Clock::new);
    // The app shuts down one microstep after the timestamp of the clock, with a warning.
    app.run();
}
