use crate::{connection, coordinate};
use raio::app::{
    Action, Assignment, Builder, InputPort, Node, OutputPort, Ports, create_node, node, run_node_as,
};
use raio::coordinator::CoordinatorHandle;
use raio::time::{MS, Time};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread;
use std::time::Duration;

/// Sends the square of 3 at 1ms and the square of 4 at 11ms, each computed on a worker thread.
#[derive(Ports)]
struct Squarer {
    node: Node,
    out: OutputPort<i64>,
}

fn slow_square(number: i64) -> i64 {
    thread::sleep(Duration::from_millis(30));
    number * number
}

#[node]
impl Squarer {
    #[task]
    async fn start(&self) {
        self.node.wait(1 * MS).await;
        self.out
            .set(self.node.spawn(async { slow_square(3) }).await);
        let external_task = self.node.spawn(async { slow_square(4) });
        self.out.set(external_task.return_after(10 * MS).await);
    }
}

#[derive(Ports)]
struct Sink {
    input: InputPort<i64>,
    /// Each value and its timestamp.
    received: Rc<RefCell<Vec<(i64, Time)>>>,
}

#[node]
impl Sink {
    #[task]
    async fn start(&self) {
        while let Some((value, timestamp)) = self.input.wait().await {
            self.received.borrow_mut().push((*value, timestamp));
        }
    }
}

/// Run a `Sink` on a thread of its own, which returns what the sink received.
fn run_sink(assignment: Assignment) -> thread::JoinHandle<Vec<(i64, Time)>> {
    thread::spawn(move || {
        let received = Rc::new(RefCell::new(Vec::new()));
        let log = received.clone();
        let constructor = move |builder: &mut Builder| Sink {
            input: builder.input(),
            received: log,
        };
        run_node_as(assignment, create_node(constructor));
        received.take()
    })
}

#[test]
fn a_task_sends_a_result_that_is_on_time_at_the_timestamp_of_the_result() {
    let (coordinator, _, assign) = coordinate(2, vec![connection((1, 0), (2, 0))]);

    let assignment = assign(1);
    let squarer = thread::spawn(move || {
        let constructor = |builder: &mut Builder| Squarer {
            node: builder.node(),
            out: builder.output(),
        };
        run_node_as(assignment, create_node(constructor));
    });
    let sink = run_sink(assign(2));

    assert_eq!(coordinator.join().unwrap(), Ok(()));
    squarer.join().unwrap();
    // Each computation takes 30ms on the wall clock.
    assert_eq!(sink.join().unwrap(), [(9, 1 * MS), (16, 11 * MS)]);
}

/// Sends the square of each of three readings of an action, computed on a worker thread and
/// returned 10ms after the reading.
#[derive(Ports)]
struct Sensor {
    node: Node,
    readings: Action<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Sensor {
    #[task]
    async fn start(&self) {
        let reading_sender = self.readings.handle();
        thread::spawn(move || {
            for reading in 1..=3 {
                thread::sleep(Duration::from_millis(50));
                reading_sender.send(reading);
            }
        });
        for _ in 0..3 {
            let reading = *self.readings.wait().await.unwrap().0;
            let external_task = self.node.spawn(async move { reading * reading });
            self.out.set(external_task.return_after(10 * MS).await);
        }
    }
}

#[test]
fn a_node_does_not_promise_the_result_of_a_call_made_at_a_wall_clock_timestamp() {
    // The action is port 0 of the sensor, and its output is port 1.
    let (coordinator, _, assign) = coordinate(2, vec![connection((1, 1), (2, 0))]);

    let assignment = assign(1);
    let sensor = thread::spawn(move || {
        let constructor = |builder: &mut Builder| Sensor {
            node: builder.node(),
            readings: builder.action(),
            out: builder.output(),
        };
        run_node_as(assignment, create_node(constructor));
    });
    let sink = run_sink(assign(2));

    // A promise for a result would be earlier than what the node promised before the reading,
    // whose timestamp it could not know.
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    sensor.join().unwrap();
    let squares: Vec<i64> = sink
        .join()
        .unwrap()
        .into_iter()
        .map(|(square, _)| square)
        .collect();
    assert_eq!(squares, [1, 4, 9]);
}

/// Runs a future on a worker thread that ends only once the test releases it.
#[derive(Ports)]
struct Spawner {
    node: Node,
    started_sender: Sender<()>,
    release_receiver: Cell<Option<Receiver<()>>>,
    /// Whether the task awaits the result, without limit.
    awaits_result: bool,
    has_shut_down: Rc<Cell<bool>>,
}

#[node]
impl Spawner {
    #[task]
    async fn start(&self) {
        let started_sender = self.started_sender.clone();
        let release_receiver = self.release_receiver.take().unwrap();
        let external_task = self.node.spawn(async move {
            started_sender.send(()).unwrap();
            release_receiver.recv().unwrap();
        });
        if self.awaits_result {
            external_task.await;
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        self.has_shut_down.set(true);
    }
}

/// Run a `Spawner` as the one node of an app. Once its future runs, call `interrupt` with the
/// coordinator's handle. Return whether the node shut down, once the node has ended, which is
/// while the future still runs.
fn run_spawner(awaits_result: bool, interrupt: fn(&CoordinatorHandle)) -> bool {
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let (started_sender, started_receiver) = channel();
    let (release_sender, release_receiver) = channel();
    let assignment = assign(1);
    let spawner = thread::spawn(move || {
        let has_shut_down = Rc::new(Cell::new(false));
        let shutdown_flag = has_shut_down.clone();
        let constructor = move |builder: &mut Builder| Spawner {
            node: builder.node(),
            started_sender,
            release_receiver: Cell::new(Some(release_receiver)),
            awaits_result,
            has_shut_down: shutdown_flag,
        };
        run_node_as(assignment, create_node(constructor));
        has_shut_down.get()
    });
    started_receiver.recv().unwrap();
    interrupt(&coordinator_handle);
    let has_shut_down = spawner.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    release_sender.send(()).unwrap();
    has_shut_down
}

#[test]
fn a_node_whose_tasks_have_ended_ends_while_a_future_that_it_spawned_still_runs() {
    assert!(run_spawner(false, |_| {}));
}

#[test]
fn an_interrupted_node_shuts_down_while_it_waits_without_limit_for_a_result() {
    assert!(run_spawner(true, |coordinator_handle| {
        coordinator_handle.shutdown_now()
    }));
}
