//! The Rust half of the Python package `raio_record`: the recording file as the Python plugins
//! `Recorder` and `Replayer` use it. It shares no state with raio's own binding, so every value
//! that it exchanges with raio is a Python object.

use std::path::PathBuf;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};
use raio::diagram::PortKind;
use raio::plugin::{Event, PluginPort};
use raio::time::Time;
use raio_record::RecordingWriter;

/// The fields of a `raio.PluginPort`: its name, its kind and its serializers.
type PyPort = (String, String, Vec<String>);

fn to_ports(ports: Vec<PyPort>) -> PyResult<Vec<PluginPort>> {
    let to_port = |(name, kind, serializers): PyPort| {
        let kind = match kind.as_str() {
            "input" => PortKind::Input,
            "output" => PortKind::Output,
            "action" => PortKind::Action,
            kind => return Err(PyValueError::new_err(format!("unknown port kind {kind:?}"))),
        };
        Ok(PluginPort {
            name,
            kind,
            serializers,
        })
    };
    ports.into_iter().map(to_port).collect()
}

/// Read a `raio.Time`.
fn to_time(time: &Bound<'_, PyAny>) -> PyResult<Time> {
    let (nanos, microstep) = (time.getattr("nanos")?, time.getattr("microstep")?);
    Ok(Time::with_microstep(nanos.extract()?, microstep.extract()?))
}

/// Writes the recording of one node. Each method writes the event of the hook that it is named
/// after.
#[pyclass(name = "RecordingWriter", module = "raio_record")]
struct PyRecordingWriter(RecordingWriter);

impl PyRecordingWriter {
    fn write(&mut self, event: Event<&[u8]>) -> PyResult<()> {
        self.0.write(&event).map_err(PyRuntimeError::new_err)
    }
}

#[pymethods]
impl PyRecordingWriter {
    /// Create the file, or replace it, and write the ports of the node.
    #[new]
    fn new(path: PathBuf, ports: Vec<PyPort>) -> PyResult<Self> {
        let writer = RecordingWriter::create(&path, &to_ports(ports)?);
        writer.map(Self).map_err(PyRuntimeError::new_err)
    }

    fn on_input(
        &mut self,
        port: usize,
        timestamp: &Bound<'_, PyAny>,
        value_timestamp: &Bound<'_, PyAny>,
        value: &[u8],
    ) -> PyResult<()> {
        self.write(Event::Input {
            port,
            timestamp: to_time(timestamp)?,
            value_timestamp: to_time(value_timestamp)?,
            value,
        })
    }

    fn on_action(
        &mut self,
        port: usize,
        timestamp: &Bound<'_, PyAny>,
        value: &[u8],
    ) -> PyResult<()> {
        let timestamp = to_time(timestamp)?;
        self.write(Event::Action {
            port,
            timestamp,
            value,
        })
    }

    fn on_close(&mut self, port: usize, timestamp: &Bound<'_, PyAny>) -> PyResult<()> {
        let timestamp = to_time(timestamp)?;
        self.write(Event::Close { port, timestamp })
    }

    fn on_result(
        &mut self,
        spawn: usize,
        timestamp: &Bound<'_, PyAny>,
        value: &[u8],
    ) -> PyResult<()> {
        let timestamp = to_time(timestamp)?;
        self.write(Event::Result {
            spawn,
            timestamp,
            value,
        })
    }

    fn on_shutdown(&mut self, timestamp: &Bound<'_, PyAny>) -> PyResult<()> {
        let timestamp = to_time(timestamp)?;
        self.write(Event::Shutdown { timestamp })
    }
}

/// Read the events of the recording of a node that has `ports`, each as `supply_events` of
/// `raio.PluginNode` takes it: the name of its hook and the arguments of that hook.
#[pyfunction]
fn read_events<'py>(
    py: Python<'py>,
    path: PathBuf,
    ports: Vec<PyPort>,
) -> PyResult<Vec<Bound<'py, PyTuple>>> {
    let events = raio_record::read_events(&path, &to_ports(ports)?);
    let events = events.map_err(PyRuntimeError::new_err)?;
    let time_type = py.import("raio")?.getattr("Time")?;
    let time = |time: Time| time_type.call1((time.nanos(), time.microstep()));
    let bytes = |value: &[u8]| PyBytes::new(py, value);
    let to_tuple = |event: &Event| match event {
        Event::Input {
            port,
            timestamp,
            value_timestamp,
            value,
        } => {
            let times = (time(*timestamp)?, time(*value_timestamp)?);
            ("on_input", port, times.0, times.1, bytes(value)).into_pyobject(py)
        }
        Event::Action {
            port,
            timestamp,
            value,
        } => ("on_action", port, time(*timestamp)?, bytes(value)).into_pyobject(py),
        Event::Close { port, timestamp } => ("on_close", port, time(*timestamp)?).into_pyobject(py),
        Event::Result {
            spawn,
            timestamp,
            value,
        } => ("on_result", spawn, time(*timestamp)?, bytes(value)).into_pyobject(py),
        Event::Shutdown { timestamp } => ("on_shutdown", time(*timestamp)?).into_pyobject(py),
    };
    events.iter().map(to_tuple).collect()
}

/// The part of `raio_record` that is written in Rust: the file of a recording.
#[pymodule]
fn _rs(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyRecordingWriter>()?;
    module.add_function(wrap_pyfunction!(read_events, module)?)
}
