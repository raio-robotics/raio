//! Shows the lag of raio nodes as a live plot in the Rerun viewer, as a plugin.
//!
//! A node is behind when its wall clock has passed the timestamp that the node is handling. A
//! [`Telemetry`] measures this lag each time its node moves to a timestamp, and sends it to a
//! Rerun viewer that already runs. The viewer shows one plot of lag against timestamp, with one
//! line for each node of the run that has the plugin.
//!
//! ```no_run
//! use raio::app::App;
//! use raio_telemetry::Telemetry;
//!
//! let mut app = App::new();
//! let source = app.create_node(|builder| builder.output::<i64>());
//! let sink = app.create_node(|builder| builder.input::<i64>());
//! app.connect(&source, &sink);
//! source.plugin(Telemetry::new());
//! sink.plugin(Telemetry::new().viewer("192.168.1.20:9876"));
//! app.run();
//! ```

use std::io::ErrorKind;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, channel, sync_channel};
use std::thread::{self, Thread};
use std::time::Duration;

use raio::node::NodeId;
use raio::plugin::{Plugin, PluginNode};
use raio::time::Time;
use rerun::blueprint::{Blueprint, TimeSeriesView};
use rerun::log::ChunkBatcherConfig;
use rerun::{
    EntityPath, EntityPathPart, RecordingStream, RecordingStreamBuilder, Scalars, SeriesLines,
    TimeColumn,
};

/// The address at which a Rerun viewer on this machine listens, unless it got another port.
pub const DEFAULT_VIEWER_ADDRESS: &str = "127.0.0.1:9876";

/// The viewer keeps one layout for each application, and shows the recordings of one application
/// together.
const APPLICATION_ID: &str = "raio";
/// The entity of the plot. The line of each node is an entity below it.
const PLOT_ENTITY: &str = "lag";
const PLOT_NAME: &str = "Lag in milliseconds";
/// The timeline of the plot: the timestamps of the nodes, as time since the start of the app.
const TIMELINE: &str = "timestamp";

/// How many measured values wait for the thread that sends them. The node drops a value that
/// finds this many waiting.
const WAITING_LAG_LIMIT: usize = 4096;
/// How often the thread sends values that wait, as one message.
const SEND_PERIOD: Duration = Duration::from_millis(20);
/// How many bytes of messages wait in Rerun's batcher for a viewer that does not take them.
/// Rerun's connection has a queue beside it, which has no documented setting. When both are
/// full, the thread waits in Rerun, and the node drops its values. With this limit, the
/// process of a node whose viewer took nothing stopped growing at 194 MiB in a measurement;
/// with Rerun's default of 100 MiB it was at 281 MiB after 25 minutes and still grew.
const WAITING_MESSAGE_BYTE_LIMIT: u64 = 1024 * 1024;
/// How long a viewer has to accept a connection at the start of the node, before it counts as
/// not running.
const VIEWER_ANSWER_LIMIT: Duration = Duration::from_secs(1);
/// How long the node waits at its end for the thread to send what is left.
const SEND_AT_END_LIMIT: Duration = Duration::from_secs(1);

/// The line of one node in the plot of the viewer. A thread of its own sends the values, so the
/// node waits neither for the viewer nor for the network.
pub struct LagLine {
    /// Each timestamp that the node moved to, with the wall clock of the node at that moment.
    lag_sender: SyncSender<(Time, Time)>,
    send_thread: Thread,
    /// Disconnects when the thread has ended.
    send_end_receiver: Receiver<()>,
}

impl LagLine {
    /// Connect to the viewer at an address, and name the line after a node of the run that
    /// `coordinator_endpoint` identifies. If no viewer answers at the address, say so on the
    /// standard error and return no line. Return a message if the address is not a host with
    /// a port.
    pub fn connect(
        viewer_address: &str,
        node_name: &str,
        node_id: NodeId,
        coordinator_endpoint: &str,
    ) -> Result<Option<Self>, String> {
        let socket_addresses: Vec<SocketAddr> = match viewer_address.to_socket_addrs() {
            Ok(socket_addresses) => socket_addresses.collect(),
            Err(error) if error.kind() == ErrorKind::InvalidInput => {
                return Err(format!(
                    "`{viewer_address}` is not the address of a viewer: {error}"
                ));
            }
            // The lookup of the host name failed: no viewer answers there.
            Err(_) => Vec::new(),
        };
        // Rerun retries a connection without end, and what tells whether it has one,
        // `GrpcSink::status`, is marked as experimental.
        let answers = |socket_address: &SocketAddr| {
            TcpStream::connect_timeout(socket_address, VIEWER_ANSWER_LIMIT).is_ok()
        };
        let line_name = format!("{node_name} {node_id}");
        if !socket_addresses.iter().any(answers) {
            let notice = format!(
                "raio_telemetry: no viewer answers at {viewer_address}, \
                 so the lag of {line_name} is not shown\n"
            );
            // `eprint!` makes one write for each part of a format string. As one argument, the
            // line does not mix with the line of another process.
            eprint!("{notice}");
            return Ok(None);
        }

        let line_entity = EntityPath::from(vec![
            EntityPathPart::new(PLOT_ENTITY),
            EntityPathPart::new(&line_name),
        ]);
        // Without a layout the viewer shows one plot for each entity. Every node of a run
        // names the same recording, so the viewer shows their lines together.
        let plot = TimeSeriesView::new(PLOT_NAME).with_origin(PLOT_ENTITY);
        let batcher_config = ChunkBatcherConfig {
            max_bytes_in_flight: WAITING_MESSAGE_BYTE_LIMIT,
            ..ChunkBatcherConfig::LOW_LATENCY
        };
        let recording = RecordingStreamBuilder::new(APPLICATION_ID)
            .recording_id(coordinator_endpoint)
            .batcher_config(batcher_config)
            .with_blueprint(Blueprint::new(plot))
            .connect_grpc_opts(format!("rerun+http://{viewer_address}/relay"))
            .expect("Rerun takes the address of a viewer that answers");
        let line_style = SeriesLines::new().with_names([line_name]);
        recording
            .log_static(line_entity.clone(), &line_style)
            .expect("Rerun takes the name of a line");

        let (lag_sender, lag_receiver) = sync_channel(WAITING_LAG_LIMIT);
        let (send_end_sender, send_end_receiver) = channel();
        let send_thread = thread::Builder::new().name("raio_telemetry".to_string());
        let send_thread = send_thread.spawn(move || {
            send_lags(&recording, &line_entity, &lag_receiver);
            // Dropping the recording stream sends what is left, and waits until the viewer has
            // it.
            drop(recording);
            drop(send_end_sender);
        });
        let send_thread = send_thread.unwrap();
        Ok(Some(Self {
            lag_sender,
            send_thread: send_thread.thread().clone(),
            send_end_receiver,
        }))
    }

    /// Add the lag of the node at a timestamp to the line: the wall clock of the node at the
    /// moment when it moved to the timestamp, minus the timestamp. Never waits: the value is
    /// dropped if the thread has not sent the ones before it.
    pub fn add(&self, timestamp: Time, wall_clock: Time) {
        match self.lag_sender.try_send((timestamp, wall_clock)) {
            Ok(()) | Err(TrySendError::Full(_)) => {}
            Err(TrySendError::Disconnected(_)) => {
                panic!("the thread that sends the lag to the viewer has stopped")
            }
        }
    }

    /// Send what is left to the viewer. Waits for it no longer than a second.
    pub fn finish(self) {
        drop(self.lag_sender);
        self.send_thread.unpark();
        // The error is the end of the thread, or the limit.
        let _ = self.send_end_receiver.recv_timeout(SEND_AT_END_LIMIT);
    }
}

/// Send the values that the node measured to the viewer, until the node has ended.
fn send_lags(
    recording: &RecordingStream,
    line_entity: &EntityPath,
    lag_receiver: &Receiver<(Time, Time)>,
) {
    let mut is_node_running = true;
    while is_node_running {
        // The thread does not wait in the channel, where each value would have to wake it,
        // which costs the node a system call. The end of the node wakes it.
        thread::park_timeout(SEND_PERIOD);
        let (mut timestamps, mut lags) = (Vec::new(), Vec::new());
        // One message has no more values than can wait, however fast the node measures.
        while timestamps.len() < WAITING_LAG_LIMIT {
            match lag_receiver.try_recv() {
                Ok((timestamp, wall_clock)) => {
                    timestamps.push(timestamp.nanos());
                    lags.push((wall_clock - timestamp).nanos() as f64 / 1e6);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    is_node_running = false;
                    break;
                }
            }
        }
        if timestamps.is_empty() {
            continue;
        }
        let timestamps = TimeColumn::new_duration_nanos(TIMELINE, timestamps);
        let lags = Scalars::new(lags).columns_of_unit_batches();
        recording
            .send_columns(line_entity.clone(), [timestamps], lags.unwrap())
            .expect("Rerun takes the values of a line");
    }
}

/// Shows the lag of a node as a line in a plot of a Rerun viewer.
///
/// The lag of a node at a timestamp is the wall clock of the node at the moment when it moves
/// to the timestamp, minus the timestamp. In fast-forward mode, and if no viewer runs at the
/// start of the node, the plugin shows nothing.
pub struct Telemetry {
    viewer_address: String,
    /// The line of the node, while the node runs and a viewer shows it.
    lag_line: Option<LagLine>,
}

impl Telemetry {
    /// A plugin that sends to the viewer on this machine, at Rerun's default address.
    pub fn new() -> Self {
        Self {
            viewer_address: DEFAULT_VIEWER_ADDRESS.to_string(),
            lag_line: None,
        }
    }

    /// Send to the viewer at `address`, such as `192.168.1.20:9876`, in place of the one on
    /// this machine.
    pub fn viewer(mut self, address: impl Into<String>) -> Self {
        self.viewer_address = address.into();
        self
    }
}

impl Plugin for Telemetry {
    fn name(&self) -> String {
        format!("Telemetry::new().viewer({:?})", self.viewer_address)
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        // In fast-forward mode the wall clock does not pace the node, so there is no lag.
        if !node.is_fast_forward {
            let lag_line = LagLine::connect(
                &self.viewer_address,
                &node.name,
                node.node_id,
                &node.coordinator_endpoint,
            );
            self.lag_line = lag_line.unwrap_or_else(|message| panic!("{message}"));
        }
    }

    fn on_advance(&mut self, timestamp: Time, wall_clock: Time) {
        if let Some(lag_line) = &self.lag_line {
            lag_line.add(timestamp, wall_clock);
        }
    }

    fn on_end(&mut self) {
        if let Some(lag_line) = self.lag_line.take() {
            lag_line.finish();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_address_of_the_viewer_is_the_one_of_rerun() {
        let rerun_address = format!("127.0.0.1:{}", rerun::DEFAULT_SERVER_PORT);
        assert_eq!(DEFAULT_VIEWER_ADDRESS, rerun_address);
    }
}
