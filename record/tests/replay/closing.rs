//! Inputs that close together, in a recorded run and in its replay.

use crate::{Log, connection, coordinate, recording_path, run_logged};
use raio::app::{Builder, InputPort, Node, OutputPort, Ports, create_node, next_event, node};
use raio::time::{MS, Time, US};
use raio_record::{Recorder, Replayer};
use std::path::Path;

/// Sends a number on each of its outputs and ends, which closes the three together.
#[derive(Ports)]
struct Feeder {
    node: Node,
    first: OutputPort<i64>,
    second: OutputPort<i64>,
    third: OutputPort<i64>,
}

#[node]
impl Feeder {
    #[task]
    async fn start(&self) {
        self.node.wait(1 * MS).await;
        self.first.set(1);
        self.second.set(2);
        self.third.set(3);
        self.node.wait(3 * MS).await;
    }
}

/// Logs what it sees of its inputs, each entry with the timestamp at which it sees it.
#[derive(Ports)]
struct Receiver {
    node: Node,
    first: InputPort<i64>,
    second: InputPort<i64>,
    third: InputPort<i64>,
    log: Log<(String, Time)>,
}

impl Receiver {
    fn log(&self, entry: &str) {
        let entry = (entry.to_string(), self.node.now());
        self.log.borrow_mut().push(entry);
    }
}

#[node]
impl Receiver {
    /// Waits for the three inputs at once.
    #[task]
    async fn wait_for_every_input(&self) {
        let triggers = || {
            vec![
                self.first.trigger(),
                self.second.trigger(),
                self.third.trigger(),
            ]
        };
        while next_event(triggers()).await {
            self.log("a value");
        }
        self.log("every input closed");
    }

    #[task]
    async fn wait_for_first(&self) {
        while self.first.wait().await.is_some() {}
        self.log("first closed");
    }

    #[task]
    async fn wait_for_second(&self) {
        while self.second.wait().await.is_some() {}
        self.log("second closed");
    }

    #[task]
    async fn wait_for_third(&self) {
        while self.third.wait().await.is_some() {}
        self.log("third closed");
    }

    /// Reads whether each input has closed, without waiting for an input.
    #[task]
    async fn read_closed(&self) {
        loop {
            let closed = [
                self.first.closed(),
                self.second.closed(),
                self.third.closed(),
            ];
            self.log(&format!("read closed as {closed:?}"));
            if closed == [true; 3] {
                break;
            }
            self.node.wait(100 * US).await;
        }
    }
}

/// Run the app with a `Recorder` or a `Replayer` of the recording at `path` on the receiver,
/// and return the log of the receiver.
fn run_app(path: &Path, is_replay: bool) -> Vec<(String, Time)> {
    // The feeder is node 1, and the receiver node 2 with its three inputs as its first ports.
    let connections = (0..3).map(|port| connection((1, port), (2, port)));
    let (coordinator, _, assign) = coordinate(2, connections.collect());
    let feeder = run_logged(assign(1), |_: Log| {
        create_node(|builder: &mut Builder| Feeder {
            node: builder.node(),
            first: builder.output(),
            second: builder.output(),
            third: builder.output(),
        })
    });
    let path = path.to_path_buf();
    let receiver = run_logged(assign(2), move |log| {
        let receiver = create_node(|builder: &mut Builder| Receiver {
            node: builder.node(),
            first: builder.input(),
            second: builder.input(),
            third: builder.input(),
            log,
        });
        match is_replay {
            false => receiver.plugin(Recorder::new(path)),
            true => receiver.plugin(Replayer::new(path)),
        }
        receiver
    });
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    feeder.join().unwrap();
    receiver.join().unwrap()
}

#[test]
fn a_replayed_node_sees_each_of_its_inputs_close_at_the_timestamp_of_the_recorded_run() {
    let path = recording_path("closing");
    let recorded = run_app(&path, false);
    let timestamp_of = |entry: &str| {
        let mut timestamps = recorded.iter().filter(|(logged, _)| logged == entry);
        let (_, timestamp) = timestamps.next().unwrap();
        assert!(timestamps.next().is_none(), "{recorded:?}");
        *timestamp
    };
    assert_eq!(timestamp_of("a value"), 1 * MS);
    // Each input closes at a timestamp of its own, after its value. The task that waits for
    // the three resumes when the last of them closes.
    let closing_timestamps = ["first closed", "second closed", "third closed"].map(timestamp_of);
    assert!(
        closing_timestamps
            .iter()
            .all(|timestamp| *timestamp > 1 * MS)
    );
    assert_eq!(
        timestamp_of("every input closed"),
        closing_timestamps.into_iter().max().unwrap()
    );
    // A task that waits for no input reads an input as closed from that timestamp on.
    for (entry, timestamp) in &recorded {
        if entry.starts_with("read closed as ") {
            let closed =
                closing_timestamps.map(|closing_timestamp| *timestamp >= closing_timestamp);
            assert_eq!(*entry, format!("read closed as {closed:?}"));
        }
    }

    for _ in 0..3 {
        assert_eq!(run_app(&path, true), recorded);
    }
}
