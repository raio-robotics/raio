//! Runs nodes with `Telemetry` in this process, with a program in place of the Rerun viewer that
//! prints what it receives.

use raio::app::{
    Assignment, Builder, CreatedNode, ExecutionMode, InputPort, Node, OutputPort, Ports,
    create_node, node, run_node_as,
};
use raio::coordinator::{self, Connection, Failure, Graph, PortId};
use raio::diagram::PortKind;
use raio::plugin::{Event, PluginPort};
use raio::time::{HOUR, MS, Time};
use raio_record::{Recorder, Replayer, read_events};
use raio_telemetry::{LagLine, Telemetry};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::mpsc::{Sender, channel};
use std::thread::{self, JoinHandle};

/// The program that stands in for the viewer: `tests/support/test_viewer.rs`.
struct TestViewer {
    program: Child,
    printed: BufReader<ChildStdout>,
    address: String,
}

impl TestViewer {
    fn start() -> Self {
        // Cargo builds the program into the `examples` directory of the profile directory
        // (`target/debug`), which is some levels above this test's own program.
        let test = std::env::current_exe().unwrap();
        let mut programs = test
            .ancestors()
            .map(|directory| directory.join("examples/test_viewer"));
        let mut program = Command::new(programs.find(|program| program.is_file()).unwrap());
        let program = program.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut program = program.spawn().unwrap();
        let mut printed = BufReader::new(program.stdout.take().unwrap());
        let mut address = String::new();
        printed.read_line(&mut address).unwrap();
        Self {
            program,
            printed,
            address: address.trim_end().to_string(),
        }
    }

    /// End the program, and return the lines that it printed for what it received.
    fn received(mut self) -> Vec<String> {
        drop(self.program.stdin.take());
        let mut printed = String::new();
        self.printed.read_to_string(&mut printed).unwrap();
        assert!(self.program.wait().unwrap().success());
        printed.lines().map(str::to_string).collect()
    }
}

impl Drop for TestViewer {
    /// End the program of a test that failed before it read what the program received, also
    /// while the test has stopped the program.
    fn drop(&mut self) {
        // For a program that has ended, as after `received`, both do nothing.
        self.program.kill().unwrap();
        self.program.wait().unwrap();
    }
}

/// The lines among `received` that start with `start`, without it.
fn lines_after<'a>(received: &'a [String], start: &str) -> Vec<&'a str> {
    let lines = received.iter();
    lines.filter_map(|line| line.strip_prefix(start)).collect()
}

/// The timestamps of the values of a line, in the order in which the viewer received them. Each
/// lag is a number of milliseconds that is not negative.
fn lag_timestamps<'a>(received: &'a [String], line_name: &str) -> Vec<&'a str> {
    let values = lines_after(received, &format!("/lag/{line_name} at timestamp "));
    let timestamp = |value: &'a str| {
        let (timestamp, lag) = value.split_once(": ").unwrap();
        assert!(lag.parse::<f64>().unwrap() >= 0.0, "{value}");
        timestamp
    };
    values.into_iter().map(timestamp).collect()
}

/// Start the coordinator of an app with this many nodes and these connections. Return its
/// thread, its address, and what gives the node with an id its assignment.
fn coordinate(
    nodes: usize,
    connections: Vec<Connection>,
) -> (
    JoinHandle<Result<(), Failure>>,
    String,
    impl Fn(usize) -> Assignment,
) {
    let graph = Graph { nodes, connections };
    let (coordinator_endpoint, coordinator, _) = coordinator::spawn(graph, HashMap::new());
    let assign = {
        let coordinator_endpoint = coordinator_endpoint.clone();
        move |node_id| Assignment {
            node_id,
            coordinator_endpoint: coordinator_endpoint.clone(),
        }
    };
    (coordinator, coordinator_endpoint, assign)
}

/// Sends a count each `period`, three times, and prints nothing: the test reads the viewer.
#[derive(Ports)]
struct Ticker {
    node: Node,
    period: Time,
    out: OutputPort<i64>,
    /// Gets each count once the node has sent it.
    count_sender: Sender<i64>,
}

#[node]
impl Ticker {
    #[task]
    async fn tick(&self) {
        for count in 1..=3 {
            self.node.wait(self.period).await;
            self.out.set(count);
            self.count_sender.send(count).unwrap();
        }
    }
}

/// Run a ticker with a plugin on a thread of its own. Return the thread, and what gets each
/// count that the ticker has sent.
fn run_ticker(
    assignment: Assignment,
    period: Time,
    execution_mode: ExecutionMode,
    add_plugins: impl FnOnce(&CreatedNode<Ticker>) + Send + 'static,
) -> (JoinHandle<()>, std::sync::mpsc::Receiver<i64>) {
    let (count_sender, count_receiver) = channel();
    let ticker = thread::spawn(move || {
        let ticker = create_node(|builder: &mut Builder| {
            builder.execution_mode(execution_mode);
            Ticker {
                node: builder.node(),
                period,
                out: builder.output(),
                count_sender,
            }
        });
        add_plugins(&ticker);
        run_node_as(assignment, ticker);
    });
    (ticker, count_receiver)
}

#[test]
fn the_viewer_gets_the_lag_of_a_node_at_each_timestamp_that_the_node_moves_to() {
    let viewer = TestViewer::start();
    let (coordinator, coordinator_endpoint, assign) = coordinate(1, Vec::new());
    let viewer_address = viewer.address.clone();
    let (ticker, _count_receiver) =
        run_ticker(assign(1), 1 * MS, ExecutionMode::Realtime, |ticker| {
            ticker.plugin(Telemetry::new().viewer(viewer_address))
        });
    ticker.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    let received = viewer.received();
    assert_eq!(
        lines_after(&received, "recording "),
        [format!("{coordinator_endpoint} of raio")]
    );
    assert_eq!(
        lines_after(&received, "line "),
        [r"/lag/Ticker\ 1 named Ticker 1"]
    );
    assert_eq!(
        lag_timestamps(&received, r"Ticker\ 1"),
        ["1ms", "2ms", "3ms"]
    );
}

/// Run two tickers with `Telemetry` as the nodes of an app, each with a period and an execution
/// mode. Return the address of the coordinator and what the viewer received.
fn run_two_tickers(modes: [(Time, ExecutionMode); 2]) -> (String, Vec<String>) {
    let viewer = TestViewer::start();
    let (coordinator, coordinator_endpoint, assign) = coordinate(2, Vec::new());
    let tickers = [1, 2].map(|node_id| {
        let (period, execution_mode) = modes[node_id - 1];
        let viewer_address = viewer.address.clone();
        run_ticker(assign(node_id), period, execution_mode, |ticker| {
            ticker.plugin(Telemetry::new().viewer(viewer_address))
        })
    });
    for (ticker, _count_receiver) in tickers {
        ticker.join().unwrap();
    }
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    (coordinator_endpoint, viewer.received())
}

#[test]
fn the_nodes_of_one_run_are_the_lines_of_one_plot_in_one_recording() {
    let (coordinator_endpoint, received) = run_two_tickers([(1 * MS, ExecutionMode::Realtime); 2]);
    // Each node names the recording and the layout: one plot of every line below `/lag`.
    let recording = format!("{coordinator_endpoint} of raio");
    assert_eq!(
        lines_after(&received, "recording "),
        [&recording, &recording]
    );
    let plot = "TimeSeries named Lag in milliseconds of /lag";
    assert_eq!(lines_after(&received, "view "), [plot, plot]);
    let layout = "made active: true, default: true";
    assert_eq!(lines_after(&received, "layout "), [layout, layout]);
    let mut line_names = lines_after(&received, "line ");
    line_names.sort();
    assert_eq!(
        line_names,
        [
            r"/lag/Ticker\ 1 named Ticker 1",
            r"/lag/Ticker\ 2 named Ticker 2"
        ]
    );
    for line_name in [r"Ticker\ 1", r"Ticker\ 2"] {
        assert_eq!(lag_timestamps(&received, line_name), ["1ms", "2ms", "3ms"]);
    }
}

#[test]
fn a_node_in_fast_forward_mode_shows_nothing_beside_a_node_in_real_time_that_has_its_line() {
    let (_, received) = run_two_tickers([
        (1 * MS, ExecutionMode::Realtime),
        (1 * HOUR, ExecutionMode::FastForward),
    ]);
    assert_eq!(lines_after(&received, "recording ").len(), 1);
    assert_eq!(
        lines_after(&received, "line "),
        [r"/lag/Ticker\ 1 named Ticker 1"]
    );
    assert_eq!(lag_timestamps(&received, r"Ticker\ 2"), [""; 0]);
}

/// Make the line of the node 1 of a run, which is a ticker, in the viewer at an address.
fn connect(viewer_address: &str) -> Result<Option<LagLine>, String> {
    LagLine::connect(viewer_address, "Ticker", 1, "run")
}

#[test]
fn the_lag_of_a_node_is_its_wall_clock_minus_its_timestamp_in_milliseconds() {
    let viewer = TestViewer::start();
    let lag_line = connect(&viewer.address).unwrap().unwrap();
    lag_line.add(10 * MS, 35 * MS);
    lag_line.finish();
    assert_eq!(
        lines_after(&viewer.received(), r"/lag/Ticker\ 1 at "),
        ["timestamp 10ms: 25"]
    );
}

/// Run the `telemetry` example with the address of a viewer. Return what it printed, and each
/// write to its standard error.
fn run_example(viewer_address: &str) -> (String, Vec<String>) {
    let test = std::env::current_exe().unwrap();
    let mut programs = test
        .ancestors()
        .map(|directory| directory.join("examples/telemetry"));
    let mut example = Command::new(programs.find(|program| program.is_file()).unwrap());
    // A datagram socket keeps each write apart, where a pipe joins them.
    let (error_receiver, error_sender) = UnixDatagram::pair().unwrap();
    let end_sender = error_sender.try_clone().unwrap();
    example
        .env("EXAMPLE_VIEWER", viewer_address)
        .stderr(OwnedFd::from(error_sender));
    // Read while the example runs: the socket holds a few hundred unread writes, and a panic
    // with a full backtrace makes more.
    let error_reader = thread::spawn(move || {
        let mut error_writes = Vec::new();
        let mut datagram = [0; 1024];
        loop {
            let length = error_receiver.recv(&mut datagram).unwrap();
            if length == 0 {
                return error_writes;
            }
            error_writes.push(String::from_utf8(datagram[..length].to_vec()).unwrap());
        }
    });
    let output = example.output().unwrap();
    // The example makes no empty write, so an empty datagram is the end of its writes.
    end_sender.send(&[]).unwrap();
    let error_writes = error_reader.join().unwrap();
    assert!(output.status.success(), "{output:?} {error_writes:?}");
    (String::from_utf8(output.stdout).unwrap(), error_writes)
}

/// What the `telemetry` example prints.
const EXAMPLE_LINES: &str = "frame 50 at 500ms took long\n\
                             frame 100 at 1s took long\n\
                             frame 150 at 1500ms took long\n\
                             frame 200 at 2s took long\n";

#[test]
fn a_node_whose_viewer_does_not_run_says_so_once_and_runs_as_without_the_plugin() {
    // Nothing listens at the port of TCPMUX.
    let viewer_address = "127.0.0.1:1";
    assert!(matches!(connect(viewer_address), Ok(None)));
    let (printed, mut error_writes) = run_example(viewer_address);
    assert_eq!(printed, EXAMPLE_LINES);
    // Each node writes its line in one write, so that the two lines do not mix.
    error_writes.sort();
    let no_viewer = "raio_telemetry: no viewer answers at 127.0.0.1:1, so the lag of";
    let camera = format!("{no_viewer} Camera 1 is not shown\n");
    let detector = format!("{no_viewer} Detector 2 is not shown\n");
    assert_eq!(error_writes, [camera, detector]);
}

#[test]
fn a_host_name_that_the_lookup_does_not_find_counts_as_no_viewer() {
    // No name ends in `invalid`.
    assert!(matches!(connect("viewer.invalid:9876"), Ok(None)));
}

#[test]
#[should_panic(expected = "`viewer` is not the address of a viewer: invalid socket address")]
fn an_address_that_is_no_host_with_a_port_stops_the_node() {
    let node = create_node(|builder: &mut Builder| builder.output::<i64>());
    node.plugin(Telemetry::new().viewer("viewer"));
    let (_, _, assign) = coordinate(1, Vec::new());
    run_node_as(assign(1), node);
}

#[test]
fn a_node_runs_on_when_its_viewer_has_ended() {
    let mut viewer = TestViewer::start();
    let (coordinator, _, assign) = coordinate(1, Vec::new());
    let viewer_address = viewer.address.clone();
    let (ticker, count_receiver) =
        run_ticker(assign(1), 100 * MS, ExecutionMode::Realtime, |ticker| {
            ticker.plugin(Telemetry::new().viewer(viewer_address))
        });
    assert_eq!(count_receiver.recv(), Ok(1));
    viewer.program.kill().unwrap();
    viewer.program.wait().unwrap();
    // The values of the two counts that follow are dropped.
    assert_eq!(count_receiver.iter().collect::<Vec<_>>(), [2, 3]);
    ticker.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
}

/// Send a signal to the viewer, which stops it or lets it continue.
fn signal(viewer: &TestViewer, signal: &str) {
    let mut kill = Command::new("kill");
    let kill = kill.args([signal, &viewer.program.id().to_string()]);
    assert!(kill.status().unwrap().success());
}

#[test]
fn a_viewer_that_takes_no_value_does_not_keep_a_node_from_its_end() {
    let viewer = TestViewer::start();
    let lag_line = connect(&viewer.address).unwrap().unwrap();
    signal(&viewer, "-STOP");
    lag_line.add(1 * MS, 1 * MS);
    // The node waits a second for the viewer to take the value, and then ends without it.
    lag_line.finish();
    signal(&viewer, "-CONT");
    viewer.received();
}

#[test]
fn a_node_that_measures_faster_than_its_thread_sends_drops_values_and_does_not_wait() {
    let viewer = TestViewer::start();
    let lag_line = connect(&viewer.address).unwrap().unwrap();
    // 4096 values can wait, and the thread sends as many every 20 milliseconds: all of these
    // would take it five seconds.
    let value_count = 1_000_000;
    for count in 0..value_count {
        lag_line.add(Time::new(count), Time::new(count));
    }
    lag_line.finish();

    let received = viewer.received();
    let timestamps = lag_timestamps(&received, r"Ticker\ 1");
    let first_timestamps = (0..4096).map(|count| Time::new(count).to_string());
    assert_eq!(timestamps[..4096], first_timestamps.collect::<Vec<_>>());
    assert!(timestamps.len() < value_count as usize);
}

/// Sends on each count that arrives, and prints nothing: the test reads the recording.
#[derive(Ports)]
struct Counter {
    count: InputPort<i64>,
    count_sender: Sender<i64>,
}

#[node]
impl Counter {
    #[reaction(count)]
    fn count(&self) {
        self.count_sender.send(*self.count.get().unwrap()).unwrap();
    }
}

/// Run a ticker and a counter that gets its counts, the counter with `Telemetry` and with a
/// plugin that records it to a file or replays it from the file. Return what a viewer received.
fn run_counter_app(recording_path: &Path, is_replay: bool) -> Vec<String> {
    let viewer = TestViewer::start();
    let port = |node_id, port_id| PortId { node_id, port_id };
    let connection = Connection {
        from: port(1, 0),
        to: port(2, 0),
        delay: Time::ZERO,
        maxwait: None,
        physical: false,
    };
    let (coordinator, _, assign) = coordinate(2, vec![connection]);
    let (ticker, _count_receiver) = run_ticker(assign(1), 1 * MS, ExecutionMode::Realtime, |_| {});
    let (viewer_address, path) = (viewer.address.clone(), recording_path.to_path_buf());
    let counter = thread::spawn(move || {
        let (count_sender, count_receiver) = channel();
        let counter = create_node(|builder: &mut Builder| Counter {
            count: builder.input(),
            count_sender,
        });
        match is_replay {
            false => counter.plugin(Recorder::new(path)),
            true => counter.plugin(Replayer::new(path)),
        }
        counter.plugin(Telemetry::new().viewer(viewer_address));
        run_node_as(assign(2), counter);
        count_receiver.iter().collect::<Vec<i64>>()
    });
    ticker.join().unwrap();
    assert_eq!(counter.join().unwrap(), [1, 2, 3]);
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    viewer.received()
}

#[test]
fn a_recording_has_no_lag_and_a_replayed_node_shows_the_lag_of_the_replay() {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let recording_path = directory.join("telemetry_counter.recording");

    // The node moves to the timestamp of each count, and to the one of the closing.
    let recorded = run_counter_app(&recording_path, false);
    let recorded_timestamps = lag_timestamps(&recorded, r"Counter\ 2");
    assert_eq!(recorded_timestamps[..3], ["1ms", "2ms", "3ms"]);
    assert_eq!(recorded_timestamps.len(), 4);

    // The recording holds the three counts and the closing of the port, and nothing else.
    let ports = [PluginPort {
        name: "count".to_string(),
        kind: PortKind::Input,
        serializers: vec!["bincode".to_string()],
    }];
    let events = read_events(&recording_path, &ports).unwrap();
    let is_count = |event: &Event| matches!(event, Event::Input { port: 0, .. });
    assert!(events[..3].iter().all(is_count), "{events:?}");
    assert!(matches!(events[3..], [Event::Close { port: 0, .. }]));

    // The viewer of the replay gets a value for each timestamp of the replayed node.
    let replayed = run_counter_app(&recording_path, true);
    assert_eq!(
        lag_timestamps(&replayed, r"Counter\ 2"),
        recorded_timestamps
    );
}

#[test]
fn telemetry() {
    let viewer = TestViewer::start();
    let (printed, error_writes) = run_example(&viewer.address);
    assert_eq!(
        (printed.as_str(), error_writes),
        (EXAMPLE_LINES, Vec::new())
    );

    let received = viewer.received();
    let frame_timestamps = (1..=220).map(|frame| (frame * 10 * MS).to_string());
    let frame_timestamps: Vec<String> = frame_timestamps.collect();
    assert_eq!(lag_timestamps(&received, r"Camera\ 1"), frame_timestamps);
    // The detector also moves to the timestamp at which the camera closes its output.
    let detector_timestamps = lag_timestamps(&received, r"Detector\ 2");
    assert_eq!(detector_timestamps[..220], frame_timestamps);
    assert_eq!(detector_timestamps.len(), 221);
    // The frame after a long one arrives 10 milliseconds into the 35 of the work.
    let late_frame = lines_after(&received, r"/lag/Detector\ 2 at timestamp 510ms: ");
    assert!(
        late_frame[0].parse::<f64>().unwrap() >= 25.0,
        "{late_frame:?}"
    );
}
