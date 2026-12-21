//! The shutdown of an app with a replayed node, whose other nodes run as usual.

use crate::{Log, connection, coordinate, recording_path, run_logged};
use raio::app::{Builder, InputPort, Node, OutputPort, Ports, create_node, node};
use raio::plugin::Plugin;
use raio::time::{MS, Time};
use raio_record::{Recorder, Replayer};
use std::cell::RefCell;
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, channel};

/// Sends a count each 30ms without end. Asks the app to shut down when it sends the count
/// `shutdown_count`, if it has one.
#[derive(Ports)]
struct Feeder {
    node: Node,
    out: OutputPort<i64>,
    shutdown_count: Option<i64>,
}

#[node]
impl Feeder {
    #[task]
    async fn start(&self) {
        for count in 1.. {
            self.node.wait(30 * MS).await;
            self.out.set(count);
            if self.shutdown_count == Some(count) {
                self.node.request_shutdown();
            }
        }
    }
}

/// Logs each count, each of five ticks and a result, and forwards what it logs. After the last
/// tick it asks the app to shut down, or tells the test to interrupt the app.
#[derive(Ports)]
struct Subject {
    node: Node,
    counts: InputPort<i64>,
    out: OutputPort<String>,
    log: Log,
    interrupt_sender: Option<Sender<()>>,
    /// Ends the future that runs until the app has ended.
    release_receiver: RefCell<Option<Receiver<()>>>,
}

impl Subject {
    fn log(&self, line: String) {
        self.out.set(line.clone());
        self.log.borrow_mut().push(line);
    }
}

#[node]
impl Subject {
    #[task]
    async fn count(&self) {
        while let Some((count, timestamp)) = self.counts.wait().await {
            self.log(format!("count {} at {timestamp}", *count));
        }
    }

    #[task]
    async fn tick(&self) {
        for tick in 1..=5 {
            self.node.wait(40 * MS).await;
            self.log(format!("tick {tick} at {}", self.node.now()));
        }
        match &self.interrupt_sender {
            None => self.node.request_shutdown(),
            // No test waits in a replay.
            Some(interrupt_sender) => drop(interrupt_sender.send(())),
        }
    }

    /// Spawns a future whose result the node never gets, then one whose result it gets.
    #[task]
    async fn compute(&self) {
        let release_receiver = self.release_receiver.take().unwrap();
        let unfinished = self.node.spawn(async move {
            let _ = release_receiver.recv();
            0
        });
        let unfinished = unfinished.physical();
        let seven = self.node.spawn(async { 7 }).return_after(1 * MS).await;
        self.log(format!("result {seven} at {}", self.node.now()));
        let zero = unfinished.await;
        self.log(format!("result {zero} at {}", self.node.now()));
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

/// Logs each line that it receives, and the timestamp at which it shuts down.
#[derive(Ports)]
struct Sink {
    node: Node,
    input: InputPort<String>,
    log: Log,
}

#[node]
impl Sink {
    #[task]
    async fn start(&self) {
        while let Some((line, timestamp)) = self.input.wait().await {
            let received = format!("received {:?} at {timestamp}", *line);
            self.log.borrow_mut().push(received);
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

/// Run the app with a `Recorder` or a `Replayer` of the recording at `path` on the subject.
/// The app ends by a request of the subject, or by an interrupt after the last tick of a
/// subject that is not replayed. Return the logs of the subject and of the sink.
fn run_app(
    path: &Path,
    is_replay: bool,
    is_interrupted: bool,
    feeder_shutdown_count: Option<i64>,
) -> [Vec<String>; 2] {
    // The feeder is node 1, the subject node 2 with the ports `counts` and `out`, and the sink
    // node 3.
    let connections = vec![connection((1, 0), (2, 0)), connection((2, 1), (3, 0))];
    let (coordinator, coordinator_handle, assign) = coordinate(3, connections);
    let feeder = run_logged(assign(1), move |_: Log| {
        create_node(|builder: &mut Builder| Feeder {
            node: builder.node(),
            out: builder.output(),
            shutdown_count: feeder_shutdown_count,
        })
    });
    let (interrupt_sender, interrupt_receiver) = channel();
    let (release_sender, release_receiver) = channel();
    let path = path.to_path_buf();
    let subject = run_logged(assign(2), move |log| {
        let subject = create_node(|builder: &mut Builder| Subject {
            node: builder.node(),
            counts: builder.input(),
            out: builder.output(),
            log,
            interrupt_sender: is_interrupted.then_some(interrupt_sender),
            release_receiver: RefCell::new(Some(release_receiver)),
        });
        match is_replay {
            false => subject.plugin(Recorder::new(path)),
            true => subject.plugin(Replayer::new(path)),
        }
        subject
    });
    let sink = run_logged(assign(3), |log| {
        create_node(|builder: &mut Builder| Sink {
            node: builder.node(),
            input: builder.input(),
            log,
        })
    });
    if is_interrupted && !is_replay {
        interrupt_receiver.recv().unwrap();
        coordinator_handle.shutdown_now();
    }
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    feeder.join().unwrap();
    let logs = [subject.join().unwrap(), sink.join().unwrap()];
    drop(release_sender);
    logs
}

#[test]
fn an_app_with_a_replayed_node_shuts_down_at_the_timestamp_of_the_recorded_shutdown() {
    let path = recording_path("shutdown");
    let recorded = run_app(&path, false, false, None);
    let [subject_log, sink_log] = &recorded;
    // The future that still runs at the shutdown gives no result.
    let results = subject_log
        .iter()
        .filter(|line| line.starts_with("result "));
    assert_eq!(results.collect::<Vec<_>>(), ["result 7 at 1ms"]);
    assert!(subject_log.contains(&"tick 5 at 200ms".to_string()));
    // The sink receives up to the last line that the subject sends, and both shut down at
    // one timestamp.
    let [.., last_line, shutdown] = &subject_log[..] else {
        panic!("{subject_log:?}");
    };
    assert!(shutdown.starts_with("shut down at "), "{subject_log:?}");
    let [.., last_received, sink_shutdown] = &sink_log[..] else {
        panic!("{sink_log:?}");
    };
    let received = format!("received {last_line:?} at ");
    assert!(last_received.starts_with(&received), "{sink_log:?}");
    assert_eq!(sink_shutdown, shutdown);

    // The replayed subject asks for the shutdown when it starts, so its outputs stay open
    // until the sink has every line, in each run.
    for _ in 0..3 {
        assert_eq!(run_app(&path, true, false, None), recorded);
    }
    // A request of another node for an earlier shutdown does not move the recorded one.
    assert_eq!(run_app(&path, true, false, Some(1)), recorded);
}

#[test]
fn a_replayed_node_shuts_down_at_the_timestamp_of_a_recorded_interrupt() {
    let path = recording_path("interrupt");
    let [recorded_log, _] = run_app(&path, false, true, None);
    let shutdown = recorded_log.last().unwrap();
    assert!(shutdown.starts_with("shut down at "), "{recorded_log:?}");
    assert!(recorded_log.contains(&"tick 5 at 200ms".to_string()));

    // No interrupt ends the replay: the app shuts down at the timestamp at which the interrupt
    // shut the recorded subject down.
    let [log, sink_log] = run_app(&path, true, true, None);
    assert_eq!(log, recorded_log);
    assert_eq!(sink_log.last().unwrap(), shutdown);
}

/// Promises its receiver 50ms, and then lets it wait until the test releases the node.
#[derive(Ports)]
struct SlowSender {
    node: Node,
    out: OutputPort<i64>,
    release_receiver: Receiver<()>,
}

#[node]
impl SlowSender {
    #[task]
    async fn start(&self) {
        self.node.wait(25 * MS).await;
        self.node.wait(25 * MS).await;
        // An error tells that the test holds no node back.
        let _ = self.release_receiver.recv();
    }
}

/// Logs each count and, with a timer, a tick each 25ms. It waits for the slow sender from 50ms
/// on. It tells the test when it has handled the count 1 and when it shuts down.
#[derive(Ports)]
struct Waiter {
    node: Node,
    counts: InputPort<i64>,
    slow: InputPort<i64>,
    log: Log,
    has_timer: bool,
    step_sender: Sender<()>,
}

#[node]
impl Waiter {
    #[reaction(counts)]
    fn count(&self) {
        let count = *self.counts.get().unwrap();
        let line = format!("count {count} at {}", self.node.now());
        self.log.borrow_mut().push(line);
        if count == 1 {
            self.step_sender.send(()).unwrap();
        }
    }

    #[task]
    async fn tick(&self) {
        if !self.has_timer {
            return;
        }
        for tick in 1.. {
            let timestamp = self.node.wait(25 * MS).await;
            let line = format!("tick {tick} at {timestamp}");
            self.log.borrow_mut().push(line);
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
        self.step_sender.send(()).unwrap();
    }
}

/// Tells the test when a value arrives that the node handles at `timestamp`.
struct Arrival {
    timestamp: Time,
    step_sender: Sender<()>,
}

impl Plugin for Arrival {
    fn on_input(&mut self, _port: usize, timestamp: Time, _value_timestamp: Time, _value: &[u8]) {
        if timestamp == self.timestamp {
            self.step_sender.send(()).unwrap();
        }
    }
}

/// Run a waiter between a feeder and a slow sender, and return its log. A recorded waiter is
/// interrupted while it waits for the slow sender, with the counts from 2 on in its queue. A
/// replayed waiter waits for no sender, and no interrupt ends its app.
fn run_waiter(path: &Path, is_replay: bool, has_timer: bool) -> Vec<String> {
    // The feeder is node 1, the slow sender node 2, and the waiter node 3 with the inputs
    // `counts` and `slow`.
    let connections = vec![connection((1, 0), (3, 0)), connection((2, 0), (3, 1))];
    let (coordinator, coordinator_handle, assign) = coordinate(3, connections);
    let feeder = run_logged(assign(1), |_: Log| {
        create_node(|builder: &mut Builder| Feeder {
            node: builder.node(),
            out: builder.output(),
            shutdown_count: None,
        })
    });
    let (release_sender, release_receiver) = channel();
    let slow_sender = run_logged(assign(2), |_: Log| {
        create_node(|builder: &mut Builder| SlowSender {
            node: builder.node(),
            out: builder.output(),
            release_receiver,
        })
    });
    let (step_sender, step_receiver) = channel();
    let path = path.to_path_buf();
    let waiter = run_logged(assign(3), move |log| {
        let waiter = create_node(|builder: &mut Builder| Waiter {
            node: builder.node(),
            counts: builder.input(),
            slow: builder.input(),
            log,
            has_timer,
            step_sender: step_sender.clone(),
        });
        if is_replay {
            waiter.plugin(Replayer::new(path));
        } else {
            waiter.plugin(Recorder::new(path));
            // The count 5 arrives when the wall clock is well past the timestamps of the
            // events that the waiter holds.
            waiter.plugin(Arrival {
                timestamp: 150 * MS,
                step_sender,
            });
        }
        waiter
    });
    if !is_replay {
        // The waiter has handled the count 1, and the count 5 has arrived.
        step_receiver.recv().unwrap();
        step_receiver.recv().unwrap();
        coordinator_handle.shutdown_now();
        // The slow sender sends nothing before the waiter has shut down.
        step_receiver.recv().unwrap();
    }
    drop(release_sender);
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    feeder.join().unwrap();
    slow_sender.join().unwrap();
    waiter.join().unwrap()
}

#[test]
fn a_replayed_node_handles_no_value_that_the_interrupted_node_held_for_a_slow_sender() {
    let path = recording_path("interrupt_with_a_queued_value");
    let recorded_log = run_waiter(&path, false, false);
    // The interrupt shuts the waiter down at the timestamp of the count 2, which it holds
    // until the slow sender promises a later timestamp.
    assert_eq!(recorded_log, ["count 1 at 30ms", "shut down at 60ms"]);
    assert_eq!(run_waiter(&path, true, false), recorded_log);
}

#[test]
fn a_replayed_node_runs_no_timer_that_the_interrupted_node_held_for_a_slow_sender() {
    let path = recording_path("interrupt_with_a_timer");
    let recorded_log = run_waiter(&path, false, true);
    // The interrupt shuts the waiter down at the timestamp of its second tick, which comes
    // before the count 2.
    let lines = ["tick 1 at 25ms", "count 1 at 30ms", "shut down at 50ms"];
    assert_eq!(recorded_log, lines);
    assert_eq!(run_waiter(&path, true, true), recorded_log);
}

/// Logs a tick each 10ms without end, and asks the app to shut down at the tick `shutdown_tick`
/// if it has one.
#[derive(Ports)]
struct Ticker {
    node: Node,
    shutdown_tick: Option<i64>,
    log: Log,
}

#[node]
impl Ticker {
    #[task]
    async fn start(&self) {
        for tick in 1.. {
            let timestamp = self.node.wait(10 * MS).await;
            let line = format!("tick {tick} at {timestamp}");
            self.log.borrow_mut().push(line);
            if self.shutdown_tick == Some(tick) {
                self.node.request_shutdown();
            }
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

/// Run an app of one ticker for each entry of `tickers`: its `shutdown_tick`, and the path of
/// the recording that it writes, or that it replays if `is_replay`. Return the log of each.
fn run_tickers(tickers: &[(Option<i64>, Option<&Path>)], is_replay: bool) -> Vec<Vec<String>> {
    let (coordinator, _, assign) = coordinate(tickers.len(), Vec::new());
    let tickers: Vec<_> = (1..)
        .zip(tickers)
        .map(|(node_id, (shutdown_tick, path))| {
            let (shutdown_tick, path) = (*shutdown_tick, path.map(Path::to_path_buf));
            run_logged(assign(node_id), move |log| {
                let ticker = create_node(|builder: &mut Builder| Ticker {
                    node: builder.node(),
                    shutdown_tick,
                    log,
                });
                match path {
                    Some(path) if is_replay => ticker.plugin(Replayer::new(path)),
                    Some(path) => ticker.plugin(Recorder::new(path)),
                    None => {}
                }
                ticker
            })
        })
        .collect();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    let logs = tickers.into_iter().map(|ticker| ticker.join().unwrap());
    logs.collect()
}

#[test]
fn two_replayed_nodes_shut_down_each_at_its_recorded_timestamp_and_the_others_at_the_later() {
    let early_path = recording_path("shutdown_at_30ms");
    let late_path = recording_path("shutdown_at_60ms");
    let early_log = run_tickers(&[(Some(3), Some(&early_path))], false).remove(0);
    let late_log = run_tickers(&[(Some(6), Some(&late_path))], false).remove(0);
    assert_eq!(early_log.last().unwrap(), "shut down at (30ms, 1)");
    assert_eq!(late_log.last().unwrap(), "shut down at (60ms, 1)");

    // The third ticker is not replayed and asks for no shutdown.
    let tickers = [
        (Some(3), Some(&*early_path)),
        (Some(6), Some(&*late_path)),
        (None, None),
    ];
    // The request of either replayed ticker can reach the coordinator first, so the app runs
    // several times. Each replayed ticker offers its recorded timestamp and takes no other.
    // The ticker that is not replayed runs on until the later of the two timestamps: it logs
    // what the ticker with the later shutdown logged.
    let logs = [early_log, late_log.clone(), late_log];
    for _ in 0..5 {
        assert_eq!(run_tickers(&tickers, true), logs);
    }
}
