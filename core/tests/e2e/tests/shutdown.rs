//! Shutdowns that a node asks for. A node that keeps its thread busy does not go on, so these
//! tests know its timestamp when the coordinator asks it.

use crate::{connection, coordinate};
use raio::app::{Builder, InputPort, Node, OutputPort, Ports, create_node, node, run_node_as};
use raio::time::{HOUR, MS, Time};
use std::cell::{Cell, RefCell};
use std::process::Command;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

/// Asks at 1ms for a shutdown, once it has kept its thread busy for `busy_time`.
#[derive(Ports)]
struct Asker {
    node: Node,
    busy_time: Duration,
    /// How long after 1ms the shutdown is asked for; `None` is one microstep.
    delay: Option<Time>,
    shutdown: Rc<Cell<Option<Time>>>,
}

#[node]
impl Asker {
    #[task]
    async fn start(&self) {
        self.node.wait(1 * MS).await;
        thread::sleep(self.busy_time);
        match self.delay {
            Some(delay) => self.node.request_shutdown_after(delay),
            None => self.node.request_shutdown(),
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        self.shutdown.set(Some(self.node.now()));
    }
}

/// Has a timer at 50ms and none in the hour after it.
#[derive(Ports)]
struct Clock {
    node: Node,
}

#[node]
impl Clock {
    #[task]
    async fn start(&self) {
        self.node.wait(50 * MS).await;
        self.node.wait(1 * HOUR).await;
    }
}

/// Run an app of one `Asker` for each pair of `busy_time` and `delay`, and of a `Clock` if the app
/// has one. Return the timestamp at which each asker shut down.
fn run_askers(askers: &[(Duration, Option<Time>)], has_clock: bool) -> Vec<Time> {
    let node_count = askers.len() + usize::from(has_clock);
    let (coordinator, _, assign) = coordinate(node_count, Vec::new());
    let askers: Vec<_> = (1..)
        .zip(askers.to_vec())
        .map(|(node_id, (busy_time, delay))| {
            let assignment = assign(node_id);
            thread::spawn(move || {
                let shutdown = Rc::new(Cell::new(None));
                let shutdown_timestamp = shutdown.clone();
                let constructor = move |builder: &mut Builder| Asker {
                    node: builder.node(),
                    busy_time,
                    delay,
                    shutdown: shutdown_timestamp,
                };
                run_node_as(assignment, create_node(constructor));
                shutdown.get().unwrap()
            })
        })
        .collect();
    let clock = has_clock.then(|| {
        let assignment = assign(node_count);
        thread::spawn(move || {
            let constructor = |builder: &mut Builder| Clock {
                node: builder.node(),
            };
            run_node_as(assignment, create_node(constructor));
        })
    });
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    if let Some(clock) = clock {
        clock.join().unwrap();
    }
    let shutdowns = askers.into_iter().map(|asker| asker.join().unwrap());
    shutdowns.collect()
}

const NOT_BUSY: Duration = Duration::ZERO;
/// Long enough for the other nodes to reach the timestamp that their wall clocks allow.
const BUSY: Duration = Duration::from_millis(500);

#[test]
fn an_app_with_one_node_shuts_down_at_the_requested_timestamp() {
    assert_eq!(run_askers(&[(NOT_BUSY, Some(20 * MS))], false), [21 * MS]);
}

#[test]
fn the_first_request_gives_the_timestamp_of_the_shutdown_when_two_nodes_ask() {
    // The second node is busy when the coordinator asks it for the shutdown at 21ms: it asks for
    // one at 51ms before it reads the question.
    let askers = [(NOT_BUSY, Some(20 * MS)), (BUSY, Some(50 * MS))];
    assert_eq!(run_askers(&askers, false), [21 * MS, 21 * MS]);
}

#[test]
fn a_node_past_the_requested_timestamp_makes_the_shutdown_later() {
    // The asker is at 1ms for half a second, and the clock, which does not wait for it, is at
    // 50ms when the coordinator asks it for the shutdown at 21ms.
    let shutdown = (50 * MS).next_microstep();
    assert_eq!(run_askers(&[(BUSY, Some(20 * MS))], true), [shutdown]);
}

#[test]
fn a_shutdown_requested_without_a_delay_is_later_if_a_node_is_past_it() {
    // The asker asks for a shutdown at (1ms, 1), and the clock is at 50ms.
    let shutdown = (50 * MS).next_microstep();
    assert_eq!(run_askers(&[(BUSY, None)], true), [shutdown]);
}

/// Run a test of this file in a process of its own, and return what the process wrote to
/// stderr: the warnings of the coordinator.
fn stderr_of_test(name: &str) -> String {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("tests::shutdown::{name}")])
        .arg("--nocapture")
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("1 passed"), "{name}: {stdout}");
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn a_shutdown_at_the_requested_timestamp_or_requested_without_a_delay_gives_no_warning() {
    // The test of the `late_shutdown` example reads the warning of a shutdown that is later.
    let on_time = "an_app_with_one_node_shuts_down_at_the_requested_timestamp";
    assert_eq!(stderr_of_test(on_time), "");
    let without_delay = "a_shutdown_requested_without_a_delay_is_later_if_a_node_is_past_it";
    assert_eq!(stderr_of_test(without_delay), "");
}

/// Sends a count each millisecond, and asks with the first for a shutdown 20ms later.
#[derive(Ports)]
struct Ticker {
    node: Node,
    out: OutputPort<i64>,
    shutdown: Rc<Cell<Option<Time>>>,
}

#[node]
impl Ticker {
    #[task]
    async fn start(&self) {
        for count in 0.. {
            self.node.wait(1 * MS).await;
            self.out.set(count);
            if count == 0 {
                self.node.request_shutdown_after(20 * MS);
            }
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        self.shutdown.set(Some(self.node.now()));
    }
}

#[derive(Ports)]
struct Sink {
    node: Node,
    input: InputPort<i64>,
    /// Each value and its timestamp.
    received: Rc<RefCell<Vec<(i64, Time)>>>,
    shutdown: Rc<Cell<Option<Time>>>,
}

#[node]
impl Sink {
    #[reaction(input)]
    fn receive(&self) {
        let value = *self.input.get().unwrap();
        self.received.borrow_mut().push((value, self.node.now()));
    }

    #[shutdown]
    fn shutdown(&self) {
        self.shutdown.set(Some(self.node.now()));
    }
}

#[test]
fn a_shutdown_can_be_requested_for_a_later_timestamp() {
    let (coordinator, _, assign) = coordinate(2, vec![connection((1, 0), (2, 0))]);
    let assignment = assign(1);
    let ticker = thread::spawn(move || {
        let shutdown = Rc::new(Cell::new(None));
        let shutdown_timestamp = shutdown.clone();
        let constructor = move |builder: &mut Builder| Ticker {
            node: builder.node(),
            out: builder.output(),
            shutdown: shutdown_timestamp,
        };
        run_node_as(assignment, create_node(constructor));
        shutdown.get()
    });
    let assignment = assign(2);
    let sink = thread::spawn(move || {
        let received = Rc::new(RefCell::new(Vec::new()));
        let shutdown = Rc::new(Cell::new(None));
        let (log, shutdown_timestamp) = (received.clone(), shutdown.clone());
        let constructor = move |builder: &mut Builder| Sink {
            node: builder.node(),
            input: builder.input(),
            received: log,
            shutdown: shutdown_timestamp,
        };
        run_node_as(assignment, create_node(constructor));
        (received.take(), shutdown.get())
    });
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    // The ticker asked at 1ms for a shutdown at 21ms. The tasks run on until the shutdown, where
    // none of them runs.
    assert_eq!(ticker.join().unwrap(), Some(21 * MS));
    let ticks: Vec<(i64, Time)> = (0..20).map(|count| (count, (count + 1) * MS)).collect();
    assert_eq!(sink.join().unwrap(), (ticks, Some(21 * MS)));
}
