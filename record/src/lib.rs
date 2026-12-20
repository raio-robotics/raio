//! Recording and replay of a raio node, as two plugins.
//!
//! A [`Recorder`] writes every event that enters its node to a file. A [`Replayer`] runs the
//! node again on the events of such a file, in place of the node's connections, of the threads
//! that feed its actions and of its spawned futures.
//!
//! ```no_run
//! use raio::app::App;
//! use raio_record::{Recorder, Replayer};
//!
//! let mut app = App::new();
//! let source = app.create_node(|builder| builder.output::<i64>());
//! let sink = app.create_node(|builder| builder.input::<i64>());
//! app.connect(&source, &sink);
//! match std::env::args().any(|argument| argument == "replay") {
//!     false => sink.plugin(Recorder::new("sink.recording")),
//!     true => sink.plugin(Replayer::new("sink.recording")),
//! }
//! app.run();
//! ```

mod recording;

use std::path::PathBuf;

use raio::plugin::{Event, Plugin, PluginNode};
use raio::runtime::TaskId;
use raio::time::Time;
pub use recording::{FOREIGN_FUTURE, RecordingWriter, read_events};

/// Records a node: writes each event that the node gets to the file at a path, with the
/// timestamp at which the node handles it.
pub struct Recorder {
    path: PathBuf,
    /// Writes the file, from the start of the node on.
    writer: Option<RecordingWriter>,
}

impl Recorder {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            writer: None,
        }
    }

    fn write(&mut self, event: Event<&[u8]>) {
        let writer = self.writer.as_mut().expect("the node has started");
        writer
            .write(&event)
            .unwrap_or_else(|message| panic!("{message}"));
    }
}

impl Plugin for Recorder {
    fn name(&self) -> String {
        format!("Recorder::new({:?})", self.path)
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        let writer = RecordingWriter::create(&self.path, &node.ports);
        self.writer = Some(writer.unwrap_or_else(|message| panic!("{message}")));
    }

    fn on_input(&mut self, port: usize, timestamp: Time, value_timestamp: Time, value: &[u8]) {
        self.write(Event::Input {
            port,
            timestamp,
            value_timestamp,
            value,
        });
    }

    fn on_action(&mut self, port: usize, timestamp: Time, value: &[u8]) {
        self.write(Event::Action {
            port,
            timestamp,
            value,
        });
    }

    fn on_close(&mut self, port: usize, timestamp: Time) {
        self.write(Event::Close { port, timestamp });
    }

    fn on_foreign_wake(&mut self, _task: TaskId, _timestamp: Time) {
        panic!("{FOREIGN_FUTURE}");
    }

    fn on_result(&mut self, spawn: usize, timestamp: Time, value: &[u8]) {
        self.write(Event::Result {
            spawn,
            timestamp,
            value,
        });
    }

    fn on_shutdown(&mut self, timestamp: Time) {
        self.write(Event::Shutdown { timestamp });
    }
}

/// Replays a node: supplies the node with the events of the recording at a path, each at its
/// recorded timestamp.
pub struct Replayer {
    path: PathBuf,
}

impl Replayer {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl Plugin for Replayer {
    fn name(&self) -> String {
        format!("Replayer::new({:?})", self.path)
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        let events = read_events(&self.path, &node.ports);
        node.supply_events(events.unwrap_or_else(|message| panic!("{message}")));
    }

    fn on_foreign_wake(&mut self, _task: TaskId, _timestamp: Time) {
        panic!("{FOREIGN_FUTURE}");
    }
}
