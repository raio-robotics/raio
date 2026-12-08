//! Relay a ROS 2 topic through a raio node back to ROS 2. `tests/roundtrip.py` runs it.
//! Configured by the environment:
//!
//! - `RELAY_FROM`, `RELAY_TO`: the topics; `RELAY_TYPE`: their message type, such as
//!   `sensor_msgs/msg/Image`; `RELAY_COUNT`: how many messages to relay before stopping.
//! - `RELAY_FROM_QOS`, `RELAY_TO_QOS`: `latched` for `Qos::latched()`, otherwise the default.
//! - `TRACE_OUT`: a directory that must not exist yet.
//!
//! The node publishes each message's bytes as it received them, without copying, so a
//! subscriber of `RELAY_TO` gets the publisher's exact bytes. `relay.jsonl` records, per
//! message, when the node's task held it and when its publish returned (`CLOCK_MONOTONIC` ns),
//! then whether the sink acknowledged everything before the node stopped.
//! After the last message the node keeps its output open for `RELAY_LINGER_MS` (default 0), so
//! that late subscribers of a latched output can still join.

use std::fmt::Write as _;
use std::path::PathBuf;

use raio::app::{Action, App, Assignment, Builder, Ports, node};
use raio::node::Node;
use raio::time::Time;
use raio_ros2::{Qos, RosInput, RosInputOptions, RosMessage, RosOutput, monotonic_ns};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn qos(name: &str) -> Qos {
    match std::env::var(name).as_deref() {
        Ok("latched") => Qos::latched(),
        _ => Qos::default(),
    }
}

#[derive(Ports)]
struct Relay {
    node: Node,
    messages: Action<RosMessage>,
}

#[node]
impl Relay {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            messages: builder.action(),
        }
    }

    #[task]
    async fn relay(&self) {
        let message_type = var("RELAY_TYPE");
        let count: usize = var("RELAY_COUNT").parse().unwrap();
        let out = PathBuf::from(var("TRACE_OUT"));
        let output = RosOutput::open(&var("RELAY_TO"), &message_type, qos("RELAY_TO_QOS"))
            .unwrap_or_else(|error| panic!("{error}"));
        let options = RosInputOptions {
            qos: qos("RELAY_FROM_QOS"),
            ..RosInputOptions::default()
        };
        let input = RosInput::start(
            &self.node,
            &var("RELAY_FROM"),
            &message_type,
            options,
            self.messages.handle(),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let mut rows = String::new();
        for _ in 0..count {
            let (message, _) = self.messages.wait().await.expect("the ROS input closed");
            let receipt = monotonic_ns();
            output.publish(message.bytes()).unwrap();
            let published = monotonic_ns();
            writeln!(
                rows,
                r#"{{"receipt_ns": {receipt}, "published_ns": {published}, "loaned": {}}}"#,
                message.is_loaned()
            )
            .unwrap();
        }
        input.stop().unwrap();
        // Closing the output would drop what is still in flight to its subscribers. Wait for up to
        // 5 s in short steps, so that the node keeps running its other tasks, such as its heartbeat.
        let mut acked = Ok(false);
        for _ in 0..50 {
            acked = output.wait_for_acknowledgements(std::time::Duration::from_millis(100));
            if !matches!(acked, Ok(false)) {
                break;
            }
            self.node.wait(Time::new(1_000_000)).await;
        }
        let acked_json = serde_json::to_string(&format!("{acked:?}")).unwrap();
        writeln!(rows, r#"{{"acked": {acked_json}}}"#).unwrap();
        std::fs::write(out.join("relay.jsonl"), rows).unwrap();
        let linger_ms: i64 = std::env::var("RELAY_LINGER_MS").map_or(0, |ms| ms.parse().unwrap());
        if linger_ms > 0 {
            // The waits for acknowledgements blocked the node without advancing its logical time,
            // so resume at the current physical time first; the linger then lasts its full length.
            self.node.await_physical(std::future::ready(())).await;
            self.node.wait(Time::new(linger_ms * 1_000_000)).await;
        }
    }
}

fn main() {
    let launcher = Assignment::from_args().is_none();
    let out = PathBuf::from(var("TRACE_OUT"));
    if launcher {
        std::fs::create_dir(&out).unwrap();
    }
    let mut app = App::new();
    app.create_node(Relay::new);
    app.run();
    if launcher {
        let cpu = [libc::RUSAGE_SELF, libc::RUSAGE_CHILDREN].map(|who| {
            let mut usage = unsafe { std::mem::zeroed::<libc::rusage>() };
            unsafe { libc::getrusage(who, &mut usage) };
            let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
            seconds(usage.ru_utime) + seconds(usage.ru_stime)
        });
        let json = format!(r#"{{"receiver_tree_cpu_s": {}}}"#, cpu[0] + cpu[1]);
        std::fs::write(out.join("cpu.json"), json).unwrap();
    }
}
