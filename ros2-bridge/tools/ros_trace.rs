//! Trace a ROS 2 Image topic through a raio node, to measure the time from publish to the node.
//! Configured by the environment:
//! `TRACE_TOPIC`, `TRACE_COUNT` and `TRACE_OUT`, a directory that must not exist yet.
//! `TRACE_COPY=1` copies every message instead of borrowing ROS buffers.
//! `TRACE_THREAD=1` takes messages on a thread of the input's own instead of on the node after
//! the middleware's callback.
//! `TRACE_DELAY_MS` blocks the node that long after each of the first 20 messages, so that
//! queued messages hold every buffer and later ones must be copied.
//!
//! For each message it records when ROS handed it over, when the node's task received it, and
//! when the task had read the header (stamp and frame id) and found the pixel data: the work a
//! consumer does before it can use the image. It hashes the bytes so the harness can check them.

use std::fmt::Write as _;
use std::path::PathBuf;

use raio::app::{Action, App, Assignment, Builder, Ports, node};
use raio::node::Node;
use raio_ros2::{RosInput, RosInputOptions, RosMessage, monotonic_ns};
use sha2::{Digest, Sha256};

#[derive(Ports)]
struct Recorder {
    node: Node,
    images: Action<RosMessage>,
}

/// The header and pixel data of a serialized sensor_msgs/msg/Image, without copying the pixels.
fn read_image(cdr: &[u8]) -> (i64, String, &[u8]) {
    let u32_at = |at: usize| u32::from_le_bytes(cdr[at..at + 4].try_into().unwrap()) as usize;
    assert_eq!(cdr[..2], [0, 1], "expects little-endian CDR");
    // After the 4-byte encapsulation: stamp (sec, nanosec), then frame_id as a sized string.
    let stamp_sec = i32::from_le_bytes(cdr[4..8].try_into().unwrap()) as i64; // int32 in ROS.
    let stamp = stamp_sec * 1_000_000_000 + u32_at(8) as i64;
    let length = u32_at(12);
    let frame_id = String::from_utf8_lossy(&cdr[16..16 + length - 1]).into_owned();
    // Then height, width, encoding, is_bigendian, step and the data sequence, 4-byte aligned.
    let mut at = (16 + length).next_multiple_of(4) + 8;
    at += 4 + u32_at(at);
    at = (at + 1).next_multiple_of(4) + 4;
    let size = u32_at(at);
    (stamp, frame_id, &cdr[at + 4..at + 4 + size])
}

#[node]
impl Recorder {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            images: builder.action(),
        }
    }

    #[task]
    async fn record(&self) {
        let topic = std::env::var("TRACE_TOPIC").unwrap();
        let count: usize = std::env::var("TRACE_COUNT").unwrap().parse().unwrap();
        let out = PathBuf::from(std::env::var("TRACE_OUT").unwrap());
        let options = RosInputOptions {
            loan: std::env::var_os("TRACE_COPY").is_none(),
            callback: std::env::var_os("TRACE_THREAD").is_none(),
            ..RosInputOptions::default()
        };
        let input = RosInput::start(
            &self.node,
            &topic,
            "sensor_msgs/msg/Image",
            options,
            self.images.handle(),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let callback = input.uses_callback();
        std::fs::write(
            out.join("input.json"),
            format!(r#"{{"callback": {callback}}}"#),
        )
        .unwrap();
        let delay: u64 = std::env::var("TRACE_DELAY_MS").map_or(0, |ms| ms.parse().unwrap());
        let mut rows = String::new();
        for index in 0..count {
            let (message, _) = self.images.wait().await.expect("the ROS input closed");
            let receipt = monotonic_ns();
            let (stamp, frame_id, pixels) = read_image(message.bytes());
            let decoded = monotonic_ns();
            assert!(!pixels.is_empty());
            let frame_id_json = serde_json::to_string(&frame_id).unwrap();
            let digest = Sha256::digest(message.bytes());
            if index < 20 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
            let mut sha = String::new();
            for byte in digest {
                write!(sha, "{byte:02x}").unwrap();
            }
            writeln!(
                rows,
                r#"{{"stamp_ns": {stamp}, "frame_id": {frame_id_json}, "ingress_ns": {}, "receipt_ns": {receipt}, "decoded_ns": {decoded}, "sent_ns": {}, "loaned": {}, "bytes": {}, "sha256": "{sha}"}}"#,
                message.taken_ns,
                message.sent_ns,
                message.is_loaned(),
                message.bytes().len()
            )
            .unwrap();
        }
        input.stop().unwrap();
        std::fs::write(out.join("camera.jsonl"), rows).unwrap();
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
