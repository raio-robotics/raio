//! Trace a camera topic and an IMU topic through two ROS inputs of one raio node, to check
//! every message and measure its delivery. Configured by the environment:
//!
//! - `TRACE_OUT`: a directory that must not exist yet.
//! - `TRACE_CAMERA_TOPIC` and `TRACE_CAMERA_COUNT`: a sensor_msgs/msg/Image topic, or count 0.
//! - `TRACE_IMU_TOPIC` and `TRACE_IMU_COUNT`: a sensor_msgs/msg/Imu topic, or count 0.
//! - `TRACE_CAMERA_QOS`, `TRACE_IMU_QOS`: `latched` for `Qos::latched()`, otherwise the default.
//! - `TRACE_THREAD=1` takes messages on a thread of each input's own instead of on the node
//!   after the middleware's callback.
//!
//! For each input it writes `<name>.jsonl`, one row per message: the header's frame id, when the
//! input took the message, when it sent it to the node and when the node's task held it
//! (`CLOCK_MONOTONIC` ns), whether the bytes were loaned, and their SHA-256. `<name>.json` says
//! whether the input used the callback, and `<name>.done` appears once the input has stopped.

use std::io::Write as _;
use std::path::PathBuf;

use raio::app::{Action, App, Assignment, Builder, Ports, node};
use raio::node::Node;
use raio_ros2::{Qos, RosInput, RosInputOptions, RosMessage, monotonic_ns};
use sha2::{Digest, Sha256};

#[derive(Ports)]
struct Recorder {
    node: Node,
    camera: Action<RosMessage>,
    imu: Action<RosMessage>,
}

/// The frame id of a serialized message whose first field is a std_msgs/msg/Header.
fn frame_id(cdr: &[u8]) -> &str {
    assert_eq!(cdr[..2], [0, 1], "expects little-endian CDR");
    // After the 4-byte encapsulation: stamp (sec, nanosec), then frame_id as a sized string.
    let length = u32::from_le_bytes(cdr[12..16].try_into().unwrap()) as usize;
    std::str::from_utf8(&cdr[16..16 + length - 1]).unwrap()
}

async fn record(node: &Node, action: &Action<RosMessage>, name: &str, message_type: &str) {
    let upper = name.to_uppercase();
    let count: usize =
        std::env::var(format!("TRACE_{upper}_COUNT")).map_or(0, |n| n.parse().unwrap());
    if count == 0 {
        return;
    }
    let topic = std::env::var(format!("TRACE_{upper}_TOPIC")).unwrap();
    let out = PathBuf::from(std::env::var("TRACE_OUT").unwrap());
    let options = RosInputOptions {
        callback: std::env::var_os("TRACE_THREAD").is_none(),
        qos: match std::env::var(format!("TRACE_{upper}_QOS")).as_deref() {
            Ok("latched") => Qos::latched(),
            _ => Qos::default(),
        },
        ..RosInputOptions::default()
    };
    let input = RosInput::start(node, &topic, message_type, options, action.handle())
        .unwrap_or_else(|error| panic!("{error}"));
    let callback = input.uses_callback();
    std::fs::write(
        out.join(format!("{name}.json")),
        format!(r#"{{"callback": {callback}}}"#),
    )
    .unwrap();
    // Rows are flushed every 100 messages, so a run that stalls shows how far it got.
    let file = std::fs::File::create_new(out.join(format!("{name}.jsonl"))).unwrap();
    let mut rows = std::io::BufWriter::new(file);
    for index in 0..count {
        let (message, _) = action.wait().await.expect("the ROS input closed");
        let receipt = monotonic_ns();
        let sha: String = Sha256::digest(message.bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        writeln!(
            rows,
            r#"{{"frame_id": {}, "ingress_ns": {}, "sent_ns": {}, "receipt_ns": {receipt}, "loaned": {}, "bytes": {}, "sha256": "{sha}"}}"#,
            serde_json::to_string(frame_id(message.bytes())).unwrap(),
            message.taken_ns,
            message.sent_ns,
            message.is_loaned(),
            message.bytes().len()
        )
        .unwrap();
        if index % 100 == 99 {
            rows.flush().unwrap();
        }
    }
    input.stop().unwrap();
    rows.flush().unwrap();
    std::fs::write(out.join(format!("{name}.done")), "").unwrap();
}

#[node]
impl Recorder {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            camera: builder.action(),
            imu: builder.action(),
        }
    }

    #[task]
    async fn cameras(&self) {
        record(&self.node, &self.camera, "camera", "sensor_msgs/msg/Image").await;
    }

    #[task]
    async fn imus(&self) {
        record(&self.node, &self.imu, "imu", "sensor_msgs/msg/Imu").await;
    }
}

fn main() {
    let launcher = Assignment::from_args().is_none();
    let out = PathBuf::from(std::env::var("TRACE_OUT").unwrap());
    if launcher {
        std::fs::create_dir(&out).unwrap();
    }
    let mut app = App::new();
    app.create_node(Recorder::new);
    app.run();
    if launcher {
        // The launcher has waited for the node, so its CPU time is counted as a child's.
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
