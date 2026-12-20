use crate::{Echo, Log, connection, coordinate, recording_path, run_logged};
use raio::app::{
    Action, Builder, ExecutionMode, InputPort, Node, OutputPort, Ports, create_node, node,
};
use raio::coordinator::Connection;
use raio::time::{MS, Time};
use raio_record::{Recorder, Replayer};
use std::cell::{Ref, RefCell};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::thread;
use std::time::Duration;

/// The number of futures that the subjects of this process have run on worker threads.
static RUN_FUTURE_COUNT: AtomicUsize = AtomicUsize::new(0);

/// Gets every kind of event that a recording holds, and logs each with its timestamp.
#[derive(Ports)]
struct Subject {
    node: Node,
    replies: InputPort<i64>,
    limits: InputPort<i64>,
    physical_limits: InputPort<i64>,
    delayed_limits: InputPort<i64>,
    readings: Action<i64>,
    counts: OutputPort<i64>,
    forwarded: OutputPort<String>,
    log: Log,
    /// Lets the slow planning end.
    release_sender: RefCell<Option<Sender<()>>>,
}

impl Subject {
    /// Log a line, and send it to the sink.
    fn log(&self, line: String) {
        self.forwarded.set(line.clone());
        self.log.borrow_mut().push(line);
    }
}

#[node]
impl Subject {
    /// Gets late values: the node goes on without the reply to each count.
    #[task]
    async fn count(&self) {
        for count in 0..2 {
            self.node.wait(1 * MS).await;
            self.counts.set(count);
            let (reply, sent_for) = self.replies.wait().await.unwrap();
            let now = self.node.now();
            self.log(format!("reply {} sent for {sent_for} at {now}", *reply));
        }
    }

    /// Gets values that are on time, and then the closing of the input.
    #[task]
    async fn limit(&self) {
        while let Some((limit, timestamp)) = self.limits.wait().await {
            self.log(format!("limit {} at {timestamp}", *limit));
        }
        self.log(format!("limits closed at {}", self.node.now()));
    }

    /// Gets the values of a physical connection, each at a timestamp of the wall clock.
    #[task]
    async fn limit_physically(&self) {
        while let Some((limit, timestamp)) = self.physical_limits.wait().await {
            self.log(format!("physical limit {} at {timestamp}", *limit));
        }
        self.log(format!("physical limits closed at {}", self.node.now()));
    }

    /// Gets the values of a delayed connection. The input closes while its last value is still
    /// to come.
    #[task]
    async fn limit_later(&self) {
        while let Some((limit, timestamp)) = self.delayed_limits.wait().await {
            self.log(format!("delayed limit {} at {timestamp}", *limit));
        }
        self.log(format!("delayed limits closed at {}", self.node.now()));
    }

    /// Gets the values of an action, a physical result for each, and the closing of the action.
    #[task]
    async fn read(&self) {
        let reading_sender = self.readings.handle();
        let (handled_sender, handled_receiver) = channel();
        thread::spawn(move || {
            for reading in 1..=2 {
                thread::sleep(Duration::from_millis(20));
                reading_sender.send(reading);
                // The task waits for the next reading, or for the closing of the action, once
                // it has the result for this one.
                handled_receiver.recv().unwrap();
            }
        });
        // The task copies each reading, so that it borrows nothing of the action while it
        // awaits the result.
        let copy = |(reading, timestamp): (Ref<'_, i64>, _)| (*reading, timestamp);
        while let Some((reading, timestamp)) = self.readings.wait().await.map(copy) {
            self.log(format!("reading {reading} at {timestamp}"));
            let doubling = self.node.spawn(async move {
                RUN_FUTURE_COUNT.fetch_add(1, Ordering::Relaxed);
                reading * 2
            });
            let double = doubling.physical().await;
            self.log(format!("double {double} at {}", self.node.now()));
            handled_sender.send(()).unwrap();
        }
        self.log(format!("readings closed at {}", self.node.now()));
    }

    /// Gets a late result, then a result that is on time.
    #[task]
    async fn plan(&self) {
        let (release_sender, release_receiver) = channel();
        *self.release_sender.borrow_mut() = Some(release_sender);
        let slow_planning = self.node.spawn(async move {
            RUN_FUTURE_COUNT.fetch_add(1, Ordering::Relaxed);
            release_receiver.recv().unwrap();
            "slow plan".to_string()
        });
        // The node goes on without the result once the wall clock has reached 3ms. The planning
        // ends after the first tick, at 40ms.
        let plan = slow_planning.return_after(3 * MS).maxwait(Time::ZERO).await;
        self.log(format!("{plan} at {}", self.node.now()));
        let planning = self.node.spawn(async {
            RUN_FUTURE_COUNT.fetch_add(1, Ordering::Relaxed);
            "plan".to_string()
        });
        let plan = planning.return_after(50 * MS).await;
        self.log(format!("{plan} at {}", self.node.now()));
    }

    /// Asks the app to shut down, at a timestamp after every other event.
    #[task]
    async fn tick(&self) {
        for tick in 1.. {
            self.node.wait(40 * MS).await;
            self.log(format!("tick {tick} at {}", self.node.now()));
            if let Some(release_sender) = self.release_sender.take() {
                // No future waits in a replay.
                let _ = release_sender.send(());
            }
            if tick == 5 {
                self.node.request_shutdown();
            }
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        self.log
            .borrow_mut()
            .push(format!("shut down at {}", self.node.now()));
    }
}

/// Sends two limits and ends, which closes its output.
#[derive(Ports)]
struct LimitSource {
    node: Node,
    out: OutputPort<i64>,
}

#[node]
impl LimitSource {
    #[task]
    async fn start(&self) {
        for limit in [100, 200] {
            self.node.wait(5 * MS).await;
            self.out.set(limit);
        }
    }
}

/// Logs each value with its timestamp.
#[derive(Ports)]
struct Sink {
    input: InputPort<String>,
    log: Log<(String, Time)>,
}

#[node]
impl Sink {
    #[task]
    async fn start(&self) {
        while let Some((value, timestamp)) = self.input.wait().await {
            self.log.borrow_mut().push((value.clone(), timestamp));
        }
    }
}

/// What a run of the app gives: the log of the subject, and what the sink received.
type Run = (Vec<String>, Vec<(String, Time)>);

/// Run the app with a plugin on the subject, which is a `Recorder` or a `Replayer` of the
/// recording at `path`.
fn run_app(path: &Path, is_replay: bool, execution_mode: ExecutionMode) -> Run {
    // The subject is node 1 with the ports `replies`, `limits`, `physical_limits`,
    // `delayed_limits`, `readings`, `counts` and `forwarded`. The echo is node 2, the source
    // of the limits node 3 and the sink node 4.
    let connections = vec![
        connection((1, 5), (2, 0)),
        // The subject never waits for the echo, so each reply is late.
        Connection {
            maxwait: Some(Time::ZERO),
            ..connection((2, 1), (1, 0))
        },
        connection((3, 0), (1, 1)),
        Connection {
            physical: true,
            ..connection((3, 0), (1, 2))
        },
        Connection {
            delay: 3 * MS,
            ..connection((3, 0), (1, 3))
        },
        connection((1, 6), (4, 0)),
    ];
    let (coordinator, _, assign) = coordinate(4, connections);

    let path = path.to_path_buf();
    let subject = run_logged(assign(1), move |log| {
        let subject = create_node(move |builder: &mut Builder| {
            builder.execution_mode(execution_mode);
            Subject {
                node: builder.node(),
                replies: builder.input(),
                limits: builder.input(),
                physical_limits: builder.input(),
                delayed_limits: builder.input(),
                readings: builder.action(),
                counts: builder.output(),
                forwarded: builder.output(),
                log,
                release_sender: RefCell::new(None),
            }
        });
        match is_replay {
            false => subject.plugin(Recorder::new(path)),
            true => subject.plugin(Replayer::new(path)),
        }
        subject
    });
    let echo = run_logged(assign(2), |_: Log| {
        create_node(|builder: &mut Builder| Echo {
            count: builder.input(),
            out: builder.output(),
        })
    });
    let limit_source = run_logged(assign(3), |_: Log| {
        create_node(|builder: &mut Builder| LimitSource {
            node: builder.node(),
            out: builder.output(),
        })
    });
    let sink = run_logged(assign(4), |log| {
        create_node(|builder: &mut Builder| Sink {
            input: builder.input(),
            log,
        })
    });

    assert_eq!(coordinator.join().unwrap(), Ok(()));
    echo.join().unwrap();
    limit_source.join().unwrap();
    (subject.join().unwrap(), sink.join().unwrap())
}

#[test]
fn a_replayed_node_logs_and_sends_what_the_recorded_node_did() {
    let path = recording_path("faithful");
    let recorded = run_app(&path, false, ExecutionMode::Realtime);
    let (log, received) = &recorded;
    let has_line = |start: &str| log.iter().any(|line| line.starts_with(start));
    // A late value and a late result are handled at a microstep.
    assert!(has_line("reply 10 sent for 1ms at ("), "{log:?}");
    assert!(has_line("slow plan at ("), "{log:?}");
    assert!(has_line("reading 2 at "), "{log:?}");
    assert!(has_line("double 4 at "), "{log:?}");
    assert!(has_line("limits closed at "), "{log:?}");
    assert!(has_line("physical limit 200 at "), "{log:?}");
    assert!(has_line("physical limits closed at "), "{log:?}");
    assert!(has_line("delayed limit 200 at 13ms"), "{log:?}");
    assert!(has_line("delayed limits closed at "), "{log:?}");
    assert!(has_line("readings closed at "), "{log:?}");
    assert_eq!(log.last().unwrap(), "shut down at (200ms, 1)");
    // The sink receives the last line that the subject logged at each timestamp.
    assert_eq!(received.last().unwrap().0, "tick 5 at 200ms");
    assert_eq!(RUN_FUTURE_COUNT.load(Ordering::Relaxed), 4);

    assert_eq!(run_app(&path, true, ExecutionMode::Realtime), recorded);
    assert_eq!(run_app(&path, true, ExecutionMode::FastForward), recorded);
    // A replayed node runs none of its futures.
    assert_eq!(RUN_FUTURE_COUNT.load(Ordering::Relaxed), 4);
}
