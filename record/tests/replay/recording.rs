use crate::{Echo, connection, coordinate, recording_path};
use raio::app::{
    Action, Assignment, Builder, CreatedNode, InputPort, Node, OutputPort, Ports, create_node,
    node, run_node_as,
};
use raio::coordinator::Connection;
use raio::diagram::PortKind;
use raio::plugin::{Event, Plugin, PluginPort};
use raio::serializer::Serializer;
use raio::serializer::bincode::BincodeSerializer;
use raio::time::{HOUR, MS, NS, Time};
use raio_record::{FOREIGN_FUTURE, Recorder, RecordingWriter, Replayer, read_events};
use std::any::Any;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::task::{Context, Poll};
use std::thread;
use std::time::Duration;

/// Writes an integer as decimal text.
struct Decimal;

impl Serializer<i64> for Decimal {
    fn name(&self) -> &str {
        "decimal"
    }

    fn serialize(&self, value: &i64) -> Vec<u8> {
        value.to_string().into_bytes()
    }

    fn deserialize(&self, bytes: &[u8]) -> i64 {
        std::str::from_utf8(bytes).unwrap().parse().unwrap()
    }
}

/// Sends a count to an `Echo` each millisecond and goes on without the reply, which is
/// therefore late. Then it gets a result and asks the app to shut down.
#[derive(Ports)]
struct Ping {
    node: Node,
    reply: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Ping {
    #[task]
    async fn start(&self) {
        for count in 0..2 {
            self.node.wait(1 * MS).await;
            self.out.set(count);
            self.reply.wait().await.unwrap();
        }
        let seven = self.node.spawn(async { 7 }).return_after(1 * MS).await;
        assert_eq!(seven, 7);
        self.node.request_shutdown();
        self.node.wait(1 * HOUR).await;
    }
}

/// The ports of a `Ping`, as a recording holds them.
fn ping_ports() -> Vec<PluginPort> {
    let port = |name: &str, kind, serializer: &str| PluginPort {
        name: name.to_string(),
        kind,
        serializers: vec![serializer.to_string()],
    };
    vec![
        port("reply", PortKind::Input, "decimal"),
        port("out", PortKind::Output, "bincode"),
    ]
}

/// Run a `Ping` with plugins and an `Echo`, whose replies are decimal text. Return what the
/// thread of the `Ping` returned.
fn run_ping(plugins: Vec<Box<dyn FnOnce(&CreatedNode<Ping>) + Send>>) -> thread::Result<()> {
    // Ping is node 1 with the ports `reply` and `out`; the echo is node 2.
    let connections = vec![
        connection((1, 1), (2, 0)),
        // Ping never waits for the echo, so each reply is late.
        Connection {
            maxwait: Some(Time::ZERO),
            ..connection((2, 1), (1, 0))
        },
    ];
    let (coordinator, coordinator_handle, assign) = coordinate(2, connections);
    let assignment = assign(1);
    let ping = thread::spawn(move || {
        let ping = create_node(|builder: &mut Builder| Ping {
            node: builder.node(),
            reply: builder.input(),
            out: builder.output(),
        });
        ping.reply.set_serializer(Decimal);
        for add_plugin in plugins {
            add_plugin(&ping);
        }
        run_node_as(assignment, ping);
    });
    let assignment = assign(2);
    let echo = thread::spawn(move || {
        let echo = create_node(|builder: &mut Builder| Echo {
            count: builder.input(),
            out: builder.output(),
        });
        echo.out.add_serializer(Decimal);
        run_node_as(assignment, echo);
    });
    let ping = ping.join();
    if ping.is_err() {
        // A launcher reports the end of the process of a node.
        coordinator_handle.node_exited(1, false);
    }
    assert_eq!(coordinator.join().unwrap().is_ok(), ping.is_ok());
    // The echo ends with the app, with a panic if the app does not start.
    let _ = echo.join();
    ping
}

/// Record a `Ping` to the recording at `path`.
fn record_ping(path: &Path) {
    let path = path.to_path_buf();
    run_ping(vec![Box::new(|ping| ping.plugin(Recorder::new(path)))]).unwrap();
}

/// The message of the panic that stopped a node.
fn message(panic: Box<dyn Any + Send>) -> String {
    panic.downcast_ref::<String>().unwrap().clone()
}

#[test]
fn a_recording_holds_each_event_with_the_timestamp_at_which_its_node_handles_it() {
    let path = recording_path("events");
    record_ping(&path);
    let microsteps = |millis: i64, microstep_count: usize| {
        (0..microstep_count).fold(millis * MS, |time, _| time.next_microstep())
    };
    assert_eq!(
        read_events(&path, &ping_ports()).unwrap(),
        [
            // A late value keeps the timestamp that it was sent for. Its value is the bytes that
            // the connection carried.
            Event::Input {
                port: 0,
                timestamp: microsteps(1, 1),
                value_timestamp: 1 * MS,
                value: b"10".to_vec(),
            },
            Event::Input {
                port: 0,
                timestamp: microsteps(2, 1),
                value_timestamp: 2 * MS,
                value: b"11".to_vec(),
            },
            Event::Result {
                spawn: 0,
                timestamp: microsteps(3, 1),
                value: BincodeSerializer.serialize(&7),
            },
            // The echo closes its output once the node has shut down, which is no event of
            // the node.
            Event::Shutdown {
                timestamp: microsteps(3, 2),
            },
        ]
    );
}

#[test]
fn the_bytes_of_a_recording_are_those_of_the_first_version_of_the_format() {
    let path = recording_path("bytes");
    let port = |name: &str, kind, serializers: &[&str]| PluginPort {
        name: name.to_string(),
        kind,
        serializers: serializers.iter().map(|name| name.to_string()).collect(),
    };
    let ports = [
        port("in", PortKind::Input, &["decimal"]),
        port("out", PortKind::Output, &["bincode", "decimal"]),
        port("act", PortKind::Action, &["bincode"]),
    ];
    let mut writer = RecordingWriter::create(&path, &ports).unwrap();
    let timestamp = Time::with_microstep(1000, 2);
    let events = [
        Event::Input {
            port: 0,
            timestamp,
            value_timestamp: 300 * NS,
            value: &b"10"[..],
        },
        Event::Action {
            port: 2,
            timestamp,
            value: b"\x07",
        },
        Event::Close { port: 2, timestamp },
        Event::Result {
            spawn: 1,
            timestamp,
            value: b"",
        },
        Event::Shutdown { timestamp },
    ];
    for event in &events {
        writer.write(event).unwrap();
    }
    // A change of these bytes is a change of the format, which gets a new first line.
    let recording: [&[u8]; 7] = [
        b"raio recording 1\n",
        // The ports: their count, then of each its name, its kind and its serializers. A
        // length and a number up to 250 take one byte.
        b"\x32\0\0\0\x03\x02in\x00\x01\x07decimal\x03out\x01\x02\x07bincode\x07decimal\
          \x03act\x02\x01\x07bincode",
        // An event: its kind, then its fields. A timestamp is its nanoseconds, which are a
        // signed number, and its microstep.
        b"\x0d\0\0\0\x00\x00\xfb\xd0\x07\x02\xfb\x58\x02\x00\x0210",
        b"\x08\0\0\0\x01\x02\xfb\xd0\x07\x02\x01\x07",
        b"\x06\0\0\0\x02\x02\xfb\xd0\x07\x02",
        b"\x07\0\0\0\x03\x01\xfb\xd0\x07\x02\x00",
        b"\x05\0\0\0\x04\xfb\xd0\x07\x02",
    ];
    assert_eq!(std::fs::read(&path).unwrap(), recording.concat());
}

#[test]
fn a_recording_starts_with_a_line_that_names_its_format_and_the_version_of_the_format() {
    let path = recording_path("first_line");
    record_ping(&path);
    assert!(
        std::fs::read(&path)
            .unwrap()
            .starts_with(b"raio recording 1\n")
    );
}

#[test]
fn a_recorder_on_a_replayed_node_writes_the_recording_again() {
    let (path, second_path) = (recording_path("first"), recording_path("second"));
    record_ping(&path);
    let (replayed_path, recorded_path) = (path.clone(), second_path.clone());
    let plugins: Vec<Box<dyn FnOnce(&CreatedNode<Ping>) + Send>> = vec![
        Box::new(|ping| ping.plugin(Recorder::new(recorded_path))),
        Box::new(|ping| ping.plugin(Replayer::new(replayed_path))),
    ];
    run_ping(plugins).unwrap();
    assert_eq!(
        std::fs::read(second_path).unwrap(),
        std::fs::read(path).unwrap()
    );
}

#[test]
fn two_replayers_stop_their_node_at_its_start_with_a_message_that_names_both() {
    let (path, second_path) = (recording_path("one_of_two"), recording_path("two_of_two"));
    record_ping(&path);
    std::fs::copy(&path, &second_path).unwrap();
    let (first, second) = (path.clone(), second_path.clone());
    let plugins: Vec<Box<dyn FnOnce(&CreatedNode<Ping>) + Send>> = vec![
        Box::new(|ping| ping.plugin(Replayer::new(first))),
        Box::new(|ping| ping.plugin(Replayer::new(second))),
    ];
    assert_eq!(
        message(run_ping(plugins).unwrap_err()),
        format!(
            "Replayer::new({path:?}) and Replayer::new({second_path:?}) both supply the events \
             of the node; a node takes one plugin that supplies events"
        )
    );
}

#[test]
fn a_recording_of_a_node_with_another_serializer_stops_the_node_at_its_start() {
    let path = recording_path("another_serializer");
    record_ping(&path);
    // This `Ping` takes its replies in bincode.
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let (assignment, replayed_path) = (assign(1), path.clone());
    let ping = thread::spawn(move || {
        let ping = create_node(|builder: &mut Builder| Ping {
            node: builder.node(),
            reply: builder.input(),
            out: builder.output(),
        });
        ping.plugin(Replayer::new(replayed_path));
        run_node_as(assignment, ping);
    });
    assert_eq!(
        message(ping.join().unwrap_err()),
        format!(
            "the recording {} does not fit the node: port 0 is an input with the serializer \
             decimal in the recording (`reply`), and an input with the serializer bincode in \
             this node (`reply`)",
            path.display()
        )
    );
    coordinator_handle.node_exited(1, false);
    assert!(coordinator.join().unwrap().is_err());
}

#[test]
fn a_recording_of_a_node_with_other_ports_names_the_first_port_that_differs() {
    let path = recording_path("other_ports");
    record_ping(&path);
    let mut ports = ping_ports();
    ports[1].kind = PortKind::Action;
    ports[1].name = "readings".to_string();
    assert_eq!(
        read_events(&path, &ports).unwrap_err(),
        format!(
            "the recording {} does not fit the node: port 1 is an output in the recording \
             (`out`), and an action with the serializer bincode in this node (`readings`)",
            path.display()
        )
    );
    assert_eq!(
        read_events(&path, &ports[..1]).unwrap_err(),
        format!(
            "the recording {} does not fit the node: the recorded node has 2 ports, and this \
             node has 1",
            path.display()
        )
    );
}

#[test]
fn a_file_that_is_no_recording_of_this_version_is_named_as_such() {
    let path = recording_path("other_version");
    // The message shows as many bytes as the first line of a recording has, also of a file
    // without a line.
    for (file, start) in [
        ("raio recording 2\nthe records", "raio recording 2\\n"),
        ("a file of another kind", "a file of another"),
    ] {
        std::fs::write(&path, file).unwrap();
        assert_eq!(
            read_events(&path, &ping_ports()).unwrap_err(),
            format!(
                "{} is not a recording that this version of raio_record reads: it starts with \
                 \"{start}\", not with \"raio recording 1\\n\"",
                path.display()
            )
        );
    }
}

/// The position of each record in the bytes of a recording, after the first line.
fn record_positions(recording: &[u8]) -> Vec<usize> {
    let mut positions = vec!["raio recording 1\n".len()];
    loop {
        let position = *positions.last().unwrap();
        let Some(length) = recording.get(position..position + 4) else {
            return positions[..positions.len() - 1].to_vec();
        };
        let length = u32::from_le_bytes(length.try_into().unwrap());
        positions.push(position + 4 + length as usize);
    }
}

#[test]
fn a_recording_ends_before_a_record_that_the_end_of_the_file_cuts() {
    let path = recording_path("cut");
    record_ping(&path);
    let recording = std::fs::read(&path).unwrap();
    let events = read_events(&path, &ping_ports()).unwrap();
    assert_eq!(events.len(), 4);
    // A node that is killed while it writes an event has not handled the event. The file then
    // ends inside the length of the record, or inside what follows the length.
    let last_record = *record_positions(&recording).last().unwrap();
    for cut_length in [last_record + 2, last_record + 4, recording.len() - 1] {
        std::fs::write(&path, &recording[..cut_length]).unwrap();
        assert_eq!(read_events(&path, &ping_ports()).unwrap(), events[..3]);
    }
}

#[test]
fn a_damaged_record_before_the_end_of_a_recording_is_named_as_such() {
    let path = recording_path("damaged");
    record_ping(&path);
    let mut recording = std::fs::read(&path).unwrap();
    // The first byte of an event is its kind, of which a recording has five. The ports are
    // the first record.
    let first_event = record_positions(&recording)[1];
    recording[first_event + 4] = 99;
    std::fs::write(&path, &recording).unwrap();
    let message = read_events(&path, &ping_ports()).unwrap_err();
    let start = format!("the recording {} has a damaged record: ", path.display());
    assert!(message.starts_with(&start), "{message}");
}

/// `/dev/full` is a file of Linux that refuses every write.
#[cfg(target_os = "linux")]
#[test]
fn a_write_that_fails_is_named_with_what_it_does_to_the_node() {
    let message = RecordingWriter::create(Path::new("/dev/full"), &ping_ports()).err();
    let start = "cannot write the recording /dev/full, so the node stops: ";
    assert!(message.as_ref().unwrap().starts_with(start), "{message:?}");
}

#[test]
fn a_recording_that_does_not_exist_is_named_as_such() {
    let path = recording_path("missing");
    let message = read_events(&path, &ping_ports()).unwrap_err();
    let start = format!("cannot open the recording {}: ", path.display());
    assert!(message.starts_with(&start), "{message}");
}

/// A future of another runtime: a thread of its own wakes the task that awaits it.
struct ThreadTimer {
    is_over: Arc<AtomicBool>,
    has_started: bool,
}

impl Future for ThreadTimer {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_over.load(Ordering::Relaxed) {
            return Poll::Ready(());
        }
        if !self.has_started {
            self.has_started = true;
            let (is_over, waker) = (self.is_over.clone(), cx.waker().clone());
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(10));
                is_over.store(true, Ordering::Relaxed);
                waker.wake();
            });
        }
        Poll::Pending
    }
}

/// Awaits a future of another runtime directly.
#[derive(Ports)]
struct ForeignWaiter {}

#[node]
impl ForeignWaiter {
    #[task]
    async fn start(&self) {
        let timer = ThreadTimer {
            is_over: Arc::new(AtomicBool::new(false)),
            has_started: false,
        };
        timer.await;
    }
}

/// Run a `ForeignWaiter` with a plugin as the one node of an app, and return the message of
/// the panic that stopped it.
fn run_foreign_waiter(plugin: impl Plugin + Send + 'static) -> String {
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let assignment = assign(1);
    let foreign_waiter = thread::spawn(move || {
        let foreign_waiter = create_node(|_: &mut Builder| ForeignWaiter {});
        foreign_waiter.plugin(plugin);
        run_node_as(assignment, foreign_waiter);
    });
    let panic = foreign_waiter.join().unwrap_err();
    coordinator_handle.node_exited(1, false);
    assert!(coordinator.join().unwrap().is_err());
    message(panic)
}

#[test]
fn a_recorded_or_replayed_node_stops_when_a_future_of_another_runtime_wakes_its_task() {
    let path = recording_path("foreign_future");
    assert_eq!(run_foreign_waiter(Recorder::new(&path)), FOREIGN_FUTURE);
    assert!(FOREIGN_FUTURE.contains("run the future with `spawn`"));
    // The recording holds what the node got until it stopped.
    assert_eq!(run_foreign_waiter(Replayer::new(&path)), FOREIGN_FUTURE);
}

/// Tells the test of each reading that it handles, and goes on once the test allows it.
#[derive(Ports)]
struct Reader {
    readings: Action<i64>,
    handled_sender: Sender<()>,
    release_receiver: Receiver<()>,
}

#[node]
impl Reader {
    #[task]
    async fn start(&self) {
        let reading_sender = self.readings.handle();
        for reading in [5, 6] {
            reading_sender.send(reading);
            self.readings.wait().await.unwrap();
            self.handled_sender.send(()).unwrap();
            self.release_receiver.recv().unwrap();
        }
    }
}

/// Run a `Reader` with a recorder as the one node of an app.
fn run_reader(
    assignment: Assignment,
    path: &Path,
    handled_sender: Sender<()>,
    release_receiver: Receiver<()>,
) -> thread::JoinHandle<()> {
    let path = path.to_path_buf();
    thread::spawn(move || {
        let reader = create_node(|builder: &mut Builder| Reader {
            readings: builder.action(),
            handled_sender,
            release_receiver,
        });
        reader.plugin(Recorder::new(path));
        run_node_as(assignment, reader);
    })
}

#[test]
fn a_recording_holds_each_event_as_soon_as_its_node_has_got_it() {
    let path = recording_path("as_soon");
    let (coordinator, _, assign) = coordinate(1, Vec::new());
    let (handled_sender, handled_receiver) = channel();
    let (release_sender, release_receiver) = channel();
    let reader = run_reader(assign(1), &path, handled_sender, release_receiver);
    let ports = [PluginPort {
        name: "readings".to_string(),
        kind: PortKind::Action,
        serializers: vec!["bincode".to_string()],
    }];
    // The node still runs, so a node that is killed loses no event that it has handled.
    for reading_count in [1, 2] {
        handled_receiver.recv().unwrap();
        let events = read_events(&path, &ports).unwrap();
        let readings = events.iter().map(|event| match event {
            Event::Action { port: 0, value, .. } => BincodeSerializer.deserialize(value),
            event => panic!("{event:?} is not a reading"),
        });
        assert_eq!(readings.collect::<Vec<i64>>(), [5, 6][..reading_count]);
        release_sender.send(()).unwrap();
    }
    reader.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
}
