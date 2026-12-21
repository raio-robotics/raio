//! The file of a recording. It starts with a line that names the format and its version. Each
//! record follows as its length, in four bytes with the lowest first, and its bincode encoding:
//! first the ports of the recorded node, then each event in the order in which the node got it.

use std::fs::File;
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::Path;

use bincode::config::standard;
use bincode::enc::write::SizeWriter;
use bincode::error::EncodeError;
use bincode::serde::{decode_from_slice, encode_into_std_write, encode_into_writer};
use raio::diagram::PortKind;
use raio::plugin::{Event, PluginPort};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// The first line of a recording. A change of the records changes the version.
const FIRST_LINE: &str = "raio recording 1\n";

/// Why a recording or a replay stops a node whose task awaits a future of another runtime.
pub const FOREIGN_FUTURE: &str = "a task of the node awaits a future of another runtime, whose \
     result raio does not see, so the node cannot be recorded or replayed; run the future with \
     `spawn`";

/// Writes the recording of one node.
pub struct RecordingWriter {
    /// Collects the small parts of a record. A large value goes to the file from the bytes that
    /// the event borrows, without a copy.
    file: BufWriter<File>,
    path: String,
}

impl RecordingWriter {
    /// Create the file, or replace it, and write the ports of the node.
    pub fn create(path: &Path, ports: &[PluginPort]) -> Result<Self, String> {
        let path = path.display().to_string();
        let file = File::create(&path)
            .map_err(|error| format!("cannot create the recording {path}: {error}"))?;
        let mut writer = Self {
            file: BufWriter::new(file),
            path,
        };
        let first_line = writer.file.write_all(FIRST_LINE.as_bytes());
        let start = first_line.and_then(|()| writer.write_record(&ports));
        start.map_err(|error| writer.refuse(error))?;
        Ok(writer)
    }

    /// Write an event. The file has the whole event when this returns, so a node that is killed
    /// loses no event that it handled.
    pub fn write(&mut self, event: &Event<&[u8]>) -> Result<(), String> {
        let written = self.write_record(event);
        written.map_err(|error| self.refuse(error))
    }

    fn write_record(&mut self, record: &impl Serialize) -> io::Result<()> {
        let mut size_writer = SizeWriter::default();
        encode_into_writer(record, &mut size_writer, standard()).unwrap();
        let length = u32::try_from(size_writer.bytes_written).map_err(|_| {
            let length = size_writer.bytes_written;
            io::Error::other(format!(
                "a record of {length} bytes is too long: a recording takes records shorter than \
                 4 GiB"
            ))
        })?;
        self.file.write_all(&length.to_le_bytes())?;
        match encode_into_std_write(record, &mut self.file, standard()) {
            Err(EncodeError::Io { inner, .. }) => return Err(inner),
            encoded => encoded.unwrap(),
        };
        self.file.flush()
    }

    /// Say why the recorder stops its node.
    fn refuse(&self, error: io::Error) -> String {
        let path = &self.path;
        format!("cannot write the recording {path}, so the node stops: {error}")
    }
}

/// Read the next record of a recording, or `None` at its end. A record that the end of the file
/// cuts is the end too: the node was killed while it wrote the record, before it handled the
/// event.
fn read_record<R: DeserializeOwned>(
    reader: &mut impl Read,
    path: &str,
) -> Result<Option<R>, String> {
    let unreadable = |error: io::Error| format!("cannot read the recording {path}: {error}");
    let mut length = [0; 4];
    match reader.read_exact(&mut length) {
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        read => read.map_err(unreadable)?,
    }
    let length = u32::from_le_bytes(length) as usize;
    let mut encoded_record = Vec::new();
    let mut record_reader = reader.by_ref().take(length as u64);
    let read_length = record_reader.read_to_end(&mut encoded_record);
    if read_length.map_err(unreadable)? < length {
        return Ok(None);
    }
    let damaged = |damage: String| format!("the recording {path} has a damaged record: {damage}");
    match decode_from_slice(&encoded_record, standard()) {
        Ok((record, decoded_length)) if decoded_length == length => Ok(Some(record)),
        Ok(_) => Err(damaged("bytes follow its content".to_string())),
        Err(error) => Err(damaged(error.to_string())),
    }
}

/// Say how a port of a recording or of a node appears in a message.
fn describe(port: &PluginPort) -> String {
    let kind = match port.kind {
        PortKind::Input => "an input",
        PortKind::Output => "an output",
        PortKind::Action => "an action",
    };
    // The serializers of an output follow from the connections of its app.
    match port.kind {
        PortKind::Output => kind.to_string(),
        _ => format!("{kind} with the serializer {}", port.serializers[0]),
    }
}

/// Read the events of the recording of a node that has `ports`, or say why the recording does
/// not fit the node.
pub fn read_events(path: &Path, ports: &[PluginPort]) -> Result<Vec<Event>, String> {
    let path = path.display().to_string();
    let file =
        File::open(&path).map_err(|error| format!("cannot open the recording {path}: {error}"))?;
    let mut reader = BufReader::new(file);
    let mut first_line = Vec::new();
    let read = (&mut reader)
        .take(FIRST_LINE.len() as u64)
        .read_to_end(&mut first_line);
    read.map_err(|error| format!("cannot read the recording {path}: {error}"))?;
    if first_line != FIRST_LINE.as_bytes() {
        let found = String::from_utf8_lossy(&first_line);
        return Err(format!(
            "{path} is not a recording that this version of raio_record reads: it starts with \
             {found:?}, not with {FIRST_LINE:?}"
        ));
    }
    let recorded_ports: Vec<PluginPort> = read_record(&mut reader, &path)?
        .ok_or_else(|| format!("the recording {path} ends before the ports of its node"))?;
    if recorded_ports.len() != ports.len() {
        return Err(format!(
            "the recording {path} does not fit the node: the recorded node has {} ports, and \
             this node has {}",
            recorded_ports.len(),
            ports.len()
        ));
    }
    for (position, (recorded_port, port)) in recorded_ports.iter().zip(ports).enumerate() {
        if describe(recorded_port) != describe(port) {
            return Err(format!(
                "the recording {path} does not fit the node: port {position} is {} in the \
                 recording (`{}`), and {} in this node (`{}`)",
                describe(recorded_port),
                recorded_port.name,
                describe(port),
                port.name
            ));
        }
    }
    let mut events = Vec::new();
    while let Some(event) = read_record(&mut reader, &path)? {
        events.push(event);
    }
    Ok(events)
}
