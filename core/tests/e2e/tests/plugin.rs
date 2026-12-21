use crate::{connection, coordinate};
use raio::app::{
    Action, Assignment, Builder, CreatedNode, ExecutionMode, InputPort, Node, OutputPort, Ports,
    create_node, node, run_node_as,
};
use raio::coordinator::{Connection, CoordinatorHandle};
use raio::plugin::{Event, Plugin, PluginNode};
use raio::runtime::TaskId;
use raio::serializer::bincode::BincodeSerializer;
use raio::serializer::{Payload, Serializer};
use raio::time::{HOUR, MS, Time, US};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// What a node and its plugins saw, each as a line, in the order in which they saw it.
type Log = Rc<RefCell<Vec<String>>>;

/// Logs each call of a hook.
struct HookLog {
    name: &'static str,
    log: Log,
}

impl HookLog {
    fn log(&self, call: String) {
        self.log.borrow_mut().push(format!("{}: {call}", self.name));
    }
}

/// Read the value of a port of `i64`, which bincode serialized.
fn number(value: &[u8]) -> i64 {
    BincodeSerializer.deserialize(value)
}

impl Plugin for HookLog {
    fn name(&self) -> String {
        self.name.to_string()
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        let port = node.ports.iter().map(|port| {
            let serializers = port.serializers.join(" and ");
            format!("{:?} {} with {serializers}", port.kind, port.name)
        });
        self.log(format!("on_start({})", port.collect::<Vec<_>>().join(", ")));
    }

    fn on_input(&mut self, port: usize, timestamp: Time, value_timestamp: Time, value: &[u8]) {
        let value = number(value);
        self.log(format!(
            "on_input({port}, {timestamp}, {value_timestamp}, {value})"
        ));
    }

    fn on_action(&mut self, port: usize, timestamp: Time, value: &[u8]) {
        self.log(format!("on_action({port}, {timestamp}, {})", number(value)));
    }

    fn on_close(&mut self, port: usize, timestamp: Time) {
        self.log(format!("on_close({port}, {timestamp})"));
    }

    fn on_foreign_wake(&mut self, _task: TaskId, timestamp: Time) {
        self.log(format!("on_foreign_wake({timestamp})"));
    }

    fn on_result(&mut self, spawn: usize, timestamp: Time, value: &[u8]) {
        self.log(format!(
            "on_result({spawn}, {timestamp}, {})",
            number(value)
        ));
    }

    fn on_shutdown(&mut self, timestamp: Time) {
        self.log(format!("on_shutdown({timestamp})"));
    }

    fn on_end(&mut self) {
        self.log("on_end()".to_string());
    }
}

/// Run a node on a thread of its own, which returns the log that `create` gave to the node and
/// to its plugins.
fn run_logged<N: 'static>(
    assignment: Assignment,
    create: impl FnOnce(Log) -> CreatedNode<N> + Send + 'static,
) -> JoinHandle<Vec<String>> {
    thread::spawn(move || {
        let log = Log::default();
        run_node_as(assignment, create(log.clone()));
        log.take()
    })
}

/// Run a node as the one node of an app, and return its log.
fn run_alone<N: 'static>(
    create: impl FnOnce(Log) -> CreatedNode<N> + Send + 'static,
) -> Vec<String> {
    let (coordinator, _, assign) = coordinate(1, Vec::new());
    let log = run_logged(assign(1), create).join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    log
}

/// Sends a count to `Pong` each millisecond and goes on without the reply, which is therefore
/// late.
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
    }
}

/// Replies to each count with the count plus 10, at the timestamp of the count.
#[derive(Ports)]
struct Pong {
    count: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Pong {
    #[reaction(count)]
    fn start(&self) {
        self.out.set(*self.count.get().unwrap() + 10);
    }
}

#[test]
fn a_plugin_gets_the_ports_of_its_node_then_each_value_of_an_input_and_its_closing() {
    // Ping is node 1 with the ports `reply` and `out`; Pong is node 2.
    let connections = vec![
        connection((1, 1), (2, 0)),
        // Ping never waits for Pong, so each reply is late.
        Connection {
            maxwait: Some(Time::ZERO),
            ..connection((2, 1), (1, 0))
        },
    ];
    let (coordinator, _, assign) = coordinate(2, connections);
    let ping = run_logged(assign(1), |log| {
        let ping = create_node(|builder: &mut Builder| Ping {
            node: builder.node(),
            reply: builder.input(),
            out: builder.output(),
        });
        ping.plugin(HookLog { name: "ping", log });
        ping
    });
    let pong = run_logged(assign(2), |log| {
        let pong = create_node(|builder: &mut Builder| Pong {
            count: builder.input(),
            out: builder.output(),
        });
        pong.plugin(HookLog { name: "pong", log });
        pong
    });
    assert_eq!(coordinator.join().unwrap(), Ok(()));

    // A late value is queued one microstep after the timestamp of the node, and keeps the
    // timestamp that it was sent for. Pong closes its output once Ping has finished, which is
    // no event of Ping.
    assert_eq!(
        ping.join().unwrap(),
        [
            "ping: on_start(Input reply with bincode, Output out with bincode)",
            "ping: on_input(0, (1ms, 1), 1ms, 10)",
            "ping: on_input(0, (2ms, 1), 2ms, 11)",
            "ping: on_end()",
        ]
    );
    let pong_log = pong.join().unwrap();
    assert_eq!(
        pong_log[..3],
        [
            "pong: on_start(Input count with bincode, Output out with bincode)",
            "pong: on_input(0, 1ms, 1ms, 0)",
            "pong: on_input(0, 2ms, 2ms, 1)",
        ]
    );
    // The closing of the output of Ping gets a timestamp from the wall clock.
    assert!(
        pong_log[3].starts_with("pong: on_close(0, "),
        "{pong_log:?}"
    );
    assert_eq!(pong_log[4..], ["pong: on_end()"]);
}

/// Logs each reading of its action and the closing of the action, as its plugins log them.
#[derive(Ports)]
struct Reader {
    node: Node,
    readings: Action<i64>,
    log: Log,
}

#[node]
impl Reader {
    #[task]
    async fn start(&self) {
        let reading_sender = self.readings.handle();
        let (handled_sender, handled_receiver) = channel();
        thread::spawn(move || {
            for reading in [5, 6] {
                reading_sender.send(reading);
                // The action closes while the task waits for its next reading.
                handled_receiver.recv().unwrap();
            }
        });
        while let Some((reading, timestamp)) = self.readings.wait().await {
            let mut log = self.log.borrow_mut();
            log.push(format!("node: on_action(0, {timestamp}, {})", *reading));
            handled_sender.send(()).unwrap();
        }
        let closing = format!("node: on_close(0, {})", self.node.now());
        self.log.borrow_mut().push(closing);
    }
}

fn create_reader(log: Log) -> CreatedNode<Reader> {
    create_node(|builder: &mut Builder| Reader {
        node: builder.node(),
        readings: builder.action(),
        log,
    })
}

#[test]
fn a_plugin_gets_each_value_of_an_action_and_its_closing_before_the_node_handles_it() {
    let log = run_alone(|log| {
        let reader = create_reader(log.clone());
        reader.plugin(HookLog { name: "node", log });
        reader
    });
    assert_eq!(log[0], "node: on_start(Action readings with bincode)");
    // The plugin gets each event before the node handles it, with the timestamp that the node
    // then sees.
    for event in [1, 3, 5] {
        assert_eq!(log[event], log[event + 1], "{log:?}");
    }
    assert!(log[1].starts_with("node: on_action(0, "), "{log:?}");
    assert!(log[1].ends_with(", 5)"), "{log:?}");
    assert!(log[3].ends_with(", 6)"), "{log:?}");
    assert!(log[5].starts_with("node: on_close(0, "), "{log:?}");
    assert_eq!(log[7..], ["node: on_end()"]);
}

#[test]
fn the_plugins_of_a_node_are_called_in_the_order_in_which_they_were_added() {
    let log = run_alone(|log| {
        let reader = create_reader(Log::default());
        for name in ["first", "second"] {
            let log = log.clone();
            reader.plugin(HookLog { name, log });
        }
        reader
    });
    assert_eq!(log.len(), 10, "{log:?}");
    for calls in log.chunks(2) {
        let call = calls[0].strip_prefix("first: ").unwrap();
        assert_eq!(calls[1], format!("second: {call}"));
    }
}

/// The timestamp at which a port closes, as the `on_close` hook gets it.
#[derive(Clone, Default)]
struct ClosingTimestamp(Rc<Cell<Option<Time>>>);

impl Plugin for ClosingTimestamp {
    fn on_close(&mut self, _port: usize, timestamp: Time) {
        self.0.set(Some(timestamp));
    }
}

/// Reads whether its action has closed every 100 microseconds, and never waits for the action.
#[derive(Ports)]
struct ClosedReader {
    node: Node,
    readings: Action<i64>,
    closing_timestamp: ClosingTimestamp,
    log: Log,
}

#[node]
impl ClosedReader {
    #[task]
    async fn start(&self) {
        drop(self.readings.handle());
        loop {
            let closing_timestamp = self.closing_timestamp.0.get();
            let is_closing_handled =
                closing_timestamp.is_some_and(|timestamp| self.node.now() >= timestamp);
            let reading = format!(
                "closed is {} and the closing is handled is {is_closing_handled}",
                self.readings.closed()
            );
            self.log.borrow_mut().push(reading);
            if is_closing_handled {
                break;
            }
            self.node.wait(100 * US).await;
        }
    }
}

#[test]
fn a_port_that_no_task_waits_for_is_closed_from_the_timestamp_that_its_plugin_gets() {
    let mut log = run_alone(|log| {
        let closing_timestamp = ClosingTimestamp::default();
        let closed_reader = create_node(|builder: &mut Builder| ClosedReader {
            node: builder.node(),
            readings: builder.action(),
            closing_timestamp: closing_timestamp.clone(),
            log,
        });
        closed_reader.plugin(closing_timestamp);
        closed_reader
    });
    // The wall clock decides how often the task reads before the closing.
    log.dedup();
    assert_eq!(
        log,
        [
            "closed is false and the closing is handled is false",
            "closed is true and the closing is handled is true",
        ]
    );
}

/// Awaits a timer of another runtime in each of two tasks.
#[derive(Ports)]
struct ForeignWaiter {
    node: Node,
    log: Log,
}

impl ForeignWaiter {
    async fn await_timer(&self, millis: u64) {
        async_io::Timer::after(Duration::from_millis(millis)).await;
        let wake = format!("node: on_foreign_wake({})", self.node.now());
        self.log.borrow_mut().push(wake);
    }
}

#[node]
impl ForeignWaiter {
    #[task]
    async fn first(&self) {
        self.await_timer(10).await;
    }

    #[task]
    async fn second(&self) {
        self.await_timer(30).await;
    }
}

#[test]
fn a_plugin_gets_the_timestamp_at_which_a_task_resumes_that_another_runtime_woke() {
    let log = run_alone(|log| {
        let foreign_waiter = create_node(|builder: &mut Builder| ForeignWaiter {
            node: builder.node(),
            log: log.clone(),
        });
        foreign_waiter.plugin(HookLog { name: "node", log });
        foreign_waiter
    });
    assert_eq!(log.len(), 6, "{log:?}");
    assert!(log[1].starts_with("node: on_foreign_wake("), "{log:?}");
    assert_eq!((&log[1], &log[3]), (&log[2], &log[4]), "{log:?}");
}

/// Spawns two futures, and gets the result of the second at an earlier timestamp.
#[derive(Ports)]
struct Squarer {
    node: Node,
}

#[node]
impl Squarer {
    #[task]
    async fn start(&self) {
        let slow_square = self.node.spawn(async { 3 * 3 }).return_after(20 * MS);
        let square = self.node.spawn(async { 4 * 4 }).return_after(10 * MS);
        assert_eq!((square.await, slow_square.await), (16, 9));
    }
}

#[test]
fn a_plugin_gets_each_result_with_the_number_of_its_spawn_in_the_order_of_the_calls() {
    let mut log = run_alone(|log| {
        let squarer = create_node(|builder: &mut Builder| Squarer {
            node: builder.node(),
        });
        squarer.plugin(HookLog { name: "node", log });
        squarer
    });
    // The results arrive in either order.
    log.sort();
    assert_eq!(
        log,
        [
            "node: on_end()",
            "node: on_result(0, 20ms, 9)",
            "node: on_result(1, 10ms, 16)",
            "node: on_start()",
        ]
    );
}

/// Ticks each millisecond, and asks the app to shut down at a tick if it has one for it.
#[derive(Ports)]
struct Ticker {
    node: Node,
    shutdown_tick: Option<i64>,
    last_tick: i64,
    /// Tells the test that the node runs.
    started_sender: Sender<()>,
    log: Log,
}

#[node]
impl Ticker {
    #[task]
    async fn start(&self) {
        self.started_sender.send(()).unwrap();
        for tick in 1..=self.last_tick {
            self.node.wait(1 * MS).await;
            if self.shutdown_tick == Some(tick) {
                self.node.request_shutdown();
            }
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("node: shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

/// Run a ticker with a plugin as the one node of an app, and call `interrupt` with the
/// coordinator's handle once the node runs. Return the log.
fn run_ticker(
    shutdown_tick: Option<i64>,
    last_tick: i64,
    interrupt: fn(&CoordinatorHandle),
) -> Vec<String> {
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let (started_sender, started_receiver) = channel();
    let ticker = run_logged(assign(1), move |log| {
        let ticker = create_node(|builder: &mut Builder| Ticker {
            node: builder.node(),
            shutdown_tick,
            last_tick,
            started_sender,
            log: log.clone(),
        });
        ticker.plugin(HookLog { name: "node", log });
        ticker
    });
    started_receiver.recv().unwrap();
    interrupt(&coordinator_handle);
    let log = ticker.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    log
}

#[test]
fn a_plugin_gets_the_timestamp_at_which_its_node_shuts_down_with_its_app() {
    assert_eq!(
        run_ticker(Some(3), i64::MAX, |_| {}),
        [
            "node: on_start()",
            "node: on_shutdown((3ms, 1))",
            "node: shut down at (3ms, 1)",
            "node: on_end()",
        ]
    );
}

#[test]
fn a_plugin_gets_the_timestamp_at_which_an_interrupt_shuts_its_node_down() {
    let log = run_ticker(None, i64::MAX, |coordinator_handle| {
        coordinator_handle.shutdown_now()
    });
    assert_eq!(log.len(), 4, "{log:?}");
    let shutdown_timestamp = log[2].strip_prefix("node: shut down at ").unwrap();
    assert_eq!(log[1], format!("node: on_shutdown({shutdown_timestamp})"));
}

#[test]
fn a_node_that_finishes_on_its_own_does_not_call_the_shutdown_hook() {
    assert_eq!(
        run_ticker(None, 2, |_| {}),
        [
            "node: on_start()",
            "node: shut down at 2ms",
            "node: on_end()"
        ]
    );
}

/// Logs what its node is at its start, each timestamp that the node moves to with whether the
/// wall clock of the node has reached it, and the shutdown.
struct AdvanceLog(Log);

impl Plugin for AdvanceLog {
    fn on_start(&mut self, node: &mut PluginNode) {
        let mode = match node.is_fast_forward {
            true => "fast-forward mode",
            false => "real time",
        };
        let (name, node_id) = (&node.name, node.node_id);
        let coordinator_endpoint = &node.coordinator_endpoint;
        let start = format!("plugin: {name} {node_id} of {coordinator_endpoint} in {mode}");
        self.0.borrow_mut().push(start);
    }

    fn on_advance(&mut self, timestamp: Time, wall_clock: Time) {
        let direction = match wall_clock >= timestamp {
            true => "behind",
            false => "ahead",
        };
        let advance = format!("plugin: on_advance({timestamp}), {direction}");
        self.0.borrow_mut().push(advance);
    }

    fn on_shutdown(&mut self, timestamp: Time) {
        let shutdown = format!("plugin: on_shutdown({timestamp})");
        self.0.borrow_mut().push(shutdown);
    }
}

/// Logs two steps, one each `period`, and then asks the app to shut down if it is to.
#[derive(Ports)]
struct Stepper {
    node: Node,
    period: Time,
    requests_shutdown: bool,
    log: Log,
}

#[node]
impl Stepper {
    #[task]
    async fn start(&self) {
        for step in 1..=2 {
            let timestamp = self.node.wait(self.period).await;
            let line = format!("node: step {step} at {timestamp}");
            self.log.borrow_mut().push(line);
        }
        if self.requests_shutdown {
            self.node.request_shutdown();
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("node: shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

/// Run two steppers with an `AdvanceLog` as the nodes of an app, the first with a period of a
/// millisecond and the second in fast-forward mode. Return the address of the coordinator and
/// both logs.
fn run_steppers(fast_forward_period: Time, requests_shutdown: bool) -> (String, [Vec<String>; 2]) {
    let (coordinator, _, assign) = coordinate(2, Vec::new());
    let coordinator_endpoint = assign(1).coordinator_endpoint;
    let run = |node_id, period, execution_mode| {
        run_logged(assign(node_id), move |log| {
            let stepper = create_node(|builder: &mut Builder| {
                builder.execution_mode(execution_mode);
                Stepper {
                    node: builder.node(),
                    period,
                    requests_shutdown,
                    log: log.clone(),
                }
            });
            stepper.plugin(AdvanceLog(log));
            stepper
        })
    };
    let steppers = [
        run(1, 1 * MS, ExecutionMode::Realtime),
        run(2, fast_forward_period, ExecutionMode::FastForward),
    ];
    let logs = steppers.map(|stepper| stepper.join().unwrap());
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    (coordinator_endpoint, logs)
}

#[test]
fn a_plugin_gets_each_timestamp_that_its_node_moves_to_before_the_node_handles_it() {
    let (coordinator_endpoint, [log, _]) = run_steppers(1 * HOUR, false);
    assert_eq!(
        log,
        [
            &format!("plugin: Stepper 1 of {coordinator_endpoint} in real time"),
            "plugin: on_advance(1ms), behind",
            "node: step 1 at 1ms",
            "plugin: on_advance(2ms), behind",
            "node: step 2 at 2ms",
            // A node that finishes on its own does not move to another timestamp.
            "node: shut down at 2ms",
        ]
    );
}

#[test]
fn a_plugin_gets_the_timestamp_of_the_shutdown_as_the_last_that_its_node_moves_to() {
    let (_, [log, _]) = run_steppers(1 * MS, true);
    let last_lines = [
        "plugin: on_advance((2ms, 1)), behind",
        "plugin: on_shutdown((2ms, 1))",
        "node: shut down at (2ms, 1)",
    ];
    assert_eq!(log[log.len() - 3..], last_lines);
}

#[test]
fn a_plugin_of_a_node_in_fast_forward_mode_gets_timestamps_that_are_ahead_of_the_wall_clock() {
    let (coordinator_endpoint, [_, log]) = run_steppers(1 * HOUR, false);
    assert_eq!(
        log,
        [
            &format!("plugin: Stepper 2 of {coordinator_endpoint} in fast-forward mode"),
            "plugin: on_advance(1h), ahead",
            "node: step 1 at 1h",
            "plugin: on_advance(2h), ahead",
            "node: step 2 at 2h",
            "node: shut down at 2h",
        ]
    );
}

/// A value whose serializer fails, as a value that no plugin reads never meets one.
#[derive(Clone)]
struct Opaque;

struct NoSerializer;

impl Serializer<Opaque> for NoSerializer {
    fn name(&self) -> &str {
        "none"
    }

    fn serialize(&self, _value: &Opaque) -> Vec<u8> {
        panic!("a node without a plugin serialized a value that stays in its process");
    }

    fn deserialize(&self, _bytes: &[u8]) -> Opaque {
        panic!("a node without a plugin deserialized a value that stays in its process");
    }
}

impl Payload for Opaque {
    fn default_serializer() -> Rc<dyn Serializer<Self>> {
        Rc::new(NoSerializer)
    }
}

/// Gets a value of an action and a result, of a type that cannot be serialized.
#[derive(Ports)]
struct OpaqueReader {
    node: Node,
    values: Action<Opaque>,
}

#[node]
impl OpaqueReader {
    #[task]
    async fn start(&self) {
        self.values.handle().send(Opaque);
        self.values.wait().await.unwrap();
        self.node.spawn(async { Opaque }).await;
    }
}

#[test]
fn a_node_without_a_plugin_serializes_no_value_of_an_action_and_no_result() {
    let log = run_alone(|_| {
        create_node(|builder: &mut Builder| OpaqueReader {
            node: builder.node(),
            values: builder.action(),
        })
    });
    assert!(log.is_empty());
}

/// Supplies the events of its node.
struct Supplier {
    name: &'static str,
    events: Vec<Event>,
}

impl Plugin for Supplier {
    fn name(&self) -> String {
        self.name.to_string()
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        node.supply_events(self.events.clone());
    }
}

/// Whether a future that a `Supplied` node spawned has run.
static HAS_FUTURE_RUN: AtomicBool = AtomicBool::new(false);

/// Logs each event that it gets, and forwards each value of its input.
#[derive(Ports)]
struct Supplied {
    node: Node,
    input: InputPort<i64>,
    readings: Action<i64>,
    out: OutputPort<i64>,
    log: Log,
}

impl Supplied {
    fn log(&self, line: String) {
        self.log.borrow_mut().push(line);
    }
}

#[node]
impl Supplied {
    #[task]
    async fn receive(&self) {
        while let Some((value, sent_for)) = self.input.wait().await {
            let now = self.node.now();
            self.log(format!("input {} sent for {sent_for} at {now}", *value));
            self.out.set(*value);
        }
        self.log(format!("input closed at {}", self.node.now()));
    }

    #[task]
    async fn read(&self) {
        // A node whose events a plugin supplies discards what its threads send.
        self.readings.handle().send(99);
        while let Some((reading, timestamp)) = self.readings.wait().await {
            self.log(format!("reading {} at {timestamp}", *reading));
        }
        self.log(format!("readings closed at {}", self.node.now()));
    }

    #[task]
    async fn compute(&self) {
        let result = self.node.spawn(async {
            HAS_FUTURE_RUN.store(true, Ordering::Relaxed);
            5
        });
        let result = result.return_after(1 * HOUR).maxwait(1 * MS).await;
        self.log(format!("result {result} at {}", self.node.now()));
        // A spawn without a supplied result never gets one.
        self.node.spawn(async { 6 }).await;
        self.log("a second result".to_string());
    }

    #[shutdown]
    fn shutdown(&self) {
        self.log(format!("shut down at {}", self.node.now()));
    }
}

fn create_supplied(log: Log, execution_mode: ExecutionMode) -> CreatedNode<Supplied> {
    create_node(|builder: &mut Builder| {
        builder.execution_mode(execution_mode);
        Supplied {
            node: builder.node(),
            input: builder.input(),
            readings: builder.action(),
            out: builder.output(),
            log,
        }
    })
}

/// Sends a number at 1ms and at 2ms.
#[derive(Ports)]
struct Source {
    node: Node,
    out: OutputPort<i64>,
}

#[node]
impl Source {
    #[task]
    async fn start(&self) {
        for number in [1000, 2000] {
            self.node.wait(1 * MS).await;
            self.out.set(number);
        }
    }
}

/// Never sends, and never promises that it will not: its action stays open and gets no value.
#[derive(Ports)]
struct SilentSource {
    readings: Action<i64>,
    out: OutputPort<i64>,
}

#[node]
impl SilentSource {
    #[task]
    async fn start(&self) {
        let _reading_sender = self.readings.handle();
        self.readings.wait().await;
    }
}

/// Logs each value with its timestamp, and the timestamp at which it shuts down.
#[derive(Ports)]
struct Sink {
    node: Node,
    input: InputPort<i64>,
    log: Log,
}

#[node]
impl Sink {
    #[task]
    async fn start(&self) {
        while let Some((value, timestamp)) = self.input.wait().await {
            let received = format!("received {} at {timestamp}", *value);
            self.log.borrow_mut().push(received);
        }
    }

    #[shutdown]
    fn shutdown(&self) {
        let shutdown = format!("shut down at {}", self.node.now());
        self.log.borrow_mut().push(shutdown);
    }
}

fn bytes(number: i64) -> Vec<u8> {
    BincodeSerializer.serialize(&number)
}

/// One event of each kind for a `Supplied` node, whose input is port 0 and whose action is
/// port 1, and a second value of the input that is late.
fn events() -> Vec<Event> {
    vec![
        Event::Input {
            port: 0,
            timestamp: 1 * MS,
            value_timestamp: 1 * MS,
            value: bytes(7),
        },
        Event::Input {
            port: 0,
            timestamp: (2 * MS).next_microstep(),
            value_timestamp: 1500 * US,
            value: bytes(8),
        },
        Event::Action {
            port: 1,
            timestamp: 3 * MS,
            value: bytes(9),
        },
        Event::Result {
            spawn: 0,
            timestamp: 4 * MS,
            value: bytes(50),
        },
        Event::Close {
            port: 0,
            timestamp: 5 * MS,
        },
        Event::Close {
            port: 1,
            timestamp: 6 * MS,
        },
        Event::Shutdown { timestamp: 7 * MS },
    ]
}

/// Run a `Supplied` node between a source, which sends or stays silent, and a sink.
/// `add_plugins` gets the node and its log. Return the log, the log of the sink, and how long
/// the app ran.
fn run_supplied(
    execution_mode: ExecutionMode,
    is_source_silent: bool,
    add_plugins: fn(&CreatedNode<Supplied>, Log),
) -> (Vec<String>, Vec<String>, Duration) {
    // The source is node 1. The supplied node is node 2 with the ports `input`, `readings`
    // and `out`. The sink is node 3.
    let source_out = if is_source_silent { 1 } else { 0 };
    let connections = vec![
        connection((1, source_out), (2, 0)),
        connection((2, 2), (3, 0)),
    ];
    let start = Instant::now();
    let (coordinator, _, assign) = coordinate(3, connections);
    let assignment = assign(1);
    let source = thread::spawn(move || match is_source_silent {
        true => {
            let constructor = |builder: &mut Builder| {
                builder.execution_mode(execution_mode);
                SilentSource {
                    readings: builder.action(),
                    out: builder.output(),
                }
            };
            run_node_as(assignment, create_node(constructor));
        }
        false => {
            let constructor = |builder: &mut Builder| {
                builder.execution_mode(execution_mode);
                Source {
                    node: builder.node(),
                    out: builder.output(),
                }
            };
            run_node_as(assignment, create_node(constructor));
        }
    });
    let supplied = run_logged(assign(2), move |log| {
        let supplied = create_supplied(log.clone(), execution_mode);
        add_plugins(&supplied, log);
        supplied
    });
    let sink = run_logged(assign(3), move |log| {
        create_node(move |builder: &mut Builder| {
            builder.execution_mode(execution_mode);
            Sink {
                node: builder.node(),
                input: builder.input(),
                log,
            }
        })
    });
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    source.join().unwrap();
    let log = supplied.join().unwrap();
    (log, sink.join().unwrap(), start.elapsed())
}

/// What the sink of a `Supplied` node logs of the events that `events` returns: the node asks
/// its app to shut down at the timestamp of the supplied shutdown.
const SINK_LOG: [&str; 3] = [
    "received 7 at 1ms",
    "received 8 at (2ms, 1)",
    "shut down at 7ms",
];

/// What a `Supplied` node logs of the events that `events` returns.
const SUPPLIED_LOG: [&str; 7] = [
    "input 7 sent for 1ms at 1ms",
    "input 8 sent for 1500us at (2ms, 1)",
    "reading 9 at 3ms",
    "result 50 at 4ms",
    "input closed at 5ms",
    "readings closed at 6ms",
    "shut down at 7ms",
];

fn add_supplier(supplied: &CreatedNode<Supplied>, _log: Log) {
    let name = "supplier";
    supplied.plugin(Supplier {
        name,
        events: events(),
    });
}

#[test]
fn a_node_gets_each_event_that_a_plugin_supplies_at_its_timestamp_and_no_other_event() {
    let (log, sink_log, elapsed) = run_supplied(ExecutionMode::Realtime, false, add_supplier);
    // The node gets neither the numbers of the source nor the reading of its own thread, and
    // does not wait for the result of its future, which does not run.
    assert_eq!(log, SUPPLIED_LOG);
    assert!(!HAS_FUTURE_RUN.load(Ordering::Relaxed));
    // The connection out of the node works as usual, and stays open until the app shuts down.
    assert_eq!(sink_log, SINK_LOG);
    // The node handles each timestamp once the wall clock has reached it.
    assert!(elapsed >= Duration::from_millis(7), "{elapsed:?}");
}

#[test]
fn a_node_whose_events_a_plugin_supplies_does_not_wait_for_a_sender() {
    // In fast-forward mode a node waits for a sender that has promised nothing, however long
    // the sender stays silent.
    let (log, sink_log, _) = run_supplied(ExecutionMode::FastForward, true, add_supplier);
    assert_eq!(log, SUPPLIED_LOG);
    assert_eq!(sink_log, SINK_LOG);
}

#[test]
fn a_node_in_fast_forward_mode_handles_supplied_events_without_waiting_for_the_wall_clock() {
    let add_supplier = |supplied: &CreatedNode<Supplied>, _log| {
        let events = vec![Event::Shutdown {
            timestamp: 1 * HOUR,
        }];
        let name = "supplier";
        supplied.plugin(Supplier { name, events });
    };
    let (log, _, elapsed) = run_supplied(ExecutionMode::FastForward, false, add_supplier);
    assert_eq!(log, ["shut down at 1h"]);
    assert!(elapsed < Duration::from_secs(60), "{elapsed:?}");
}

#[test]
fn the_plugins_of_a_node_get_each_event_that_a_plugin_supplies_at_the_start_of_the_node() {
    let (log, _, _) = run_supplied(ExecutionMode::FastForward, false, |supplied, log| {
        let name = "observer";
        supplied.plugin(HookLog {
            name,
            log: log.clone(),
        });
        add_supplier(supplied, log);
    });
    let ports = "Input input with bincode, Action readings with bincode, Output out with bincode";
    assert_eq!(
        log[..8],
        [
            format!("observer: on_start({ports})").as_str(),
            "observer: on_input(0, 1ms, 1ms, 7)",
            "observer: on_input(0, (2ms, 1), 1500us, 8)",
            "observer: on_action(1, 3ms, 9)",
            "observer: on_result(0, 4ms, 50)",
            "observer: on_close(0, 5ms)",
            "observer: on_close(1, 6ms)",
            "observer: on_shutdown(7ms)",
        ]
    );
    assert_eq!(log[8..15], SUPPLIED_LOG);
    assert_eq!(log[15..], ["observer: on_end()"]);
}

#[test]
fn two_plugins_that_supply_the_events_of_one_node_stop_it_at_its_start() {
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let supplied = run_logged(assign(1), |log| {
        let supplied = create_supplied(log, ExecutionMode::Realtime);
        for name in ["first replayer", "second replayer"] {
            let events = Vec::new();
            supplied.plugin(Supplier { name, events });
        }
        supplied
    });
    let panic = supplied.join().unwrap_err();
    assert_eq!(
        panic.downcast_ref::<String>().unwrap(),
        "first replayer and second replayer both supply the events of the node; a node takes \
         one plugin that supplies events"
    );
    // A launcher reports the end of the process of a node.
    coordinator_handle.node_exited(1, false);
    assert!(coordinator.join().unwrap().is_err());
}

#[test]
fn an_interrupt_shuts_a_node_down_before_the_shutdown_that_a_plugin_supplied() {
    let (coordinator, coordinator_handle, assign) = coordinate(1, Vec::new());
    let (started_sender, started_receiver) = channel();
    let ticker = run_logged(assign(1), move |log| {
        let ticker = create_node(|builder: &mut Builder| Ticker {
            node: builder.node(),
            shutdown_tick: None,
            last_tick: i64::MAX,
            started_sender,
            log,
        });
        let events = vec![Event::Shutdown {
            timestamp: 1 * HOUR,
        }];
        let name = "supplier";
        ticker.plugin(Supplier { name, events });
        ticker
    });
    started_receiver.recv().unwrap();
    coordinator_handle.shutdown_now();
    let log = ticker.join().unwrap();
    assert_eq!(coordinator.join().unwrap(), Ok(()));
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0].starts_with("node: shut down at "), "{log:?}");
    assert_ne!(log[0], "node: shut down at 1h");
}
