//! The Rust half of the Python package `raio_telemetry`: the line of a node in the plot of the
//! viewer, as the Python plugin `Telemetry` uses it. It shares no state with raio's own
//! binding, so every value that it exchanges with raio is a Python object.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use raio::time::Time;
use raio_telemetry::{DEFAULT_VIEWER_ADDRESS, LagLine};

/// Read the nanoseconds of a `raio.Time`. A plot does not show the microstep.
fn to_time(time: &Bound<'_, PyAny>) -> PyResult<Time> {
    Ok(Time::new(time.getattr("nanos")?.extract()?))
}

/// The line of one node in the plot of the viewer. Only the thread of the node uses it.
#[pyclass(name = "LagLine", module = "raio_telemetry", unsendable)]
struct PyLagLine(Option<LagLine>);

#[pymethods]
impl PyLagLine {
    /// Connect to the viewer at an address, and name the line after a node of the run that
    /// `coordinator_endpoint` identifies. If no viewer answers at the address, say so on the
    /// standard error and return `None`.
    #[staticmethod]
    fn connect(
        viewer_address: &str,
        node_name: &str,
        node_id: usize,
        coordinator_endpoint: &str,
    ) -> PyResult<Option<Self>> {
        let lag_line = LagLine::connect(viewer_address, node_name, node_id, coordinator_endpoint);
        let lag_line = lag_line.map_err(PyValueError::new_err)?;
        Ok(lag_line.map(|lag_line| Self(Some(lag_line))))
    }

    /// Add the lag of the node at a timestamp to the line. Never waits.
    fn add(&self, timestamp: &Bound<'_, PyAny>, wall_clock: &Bound<'_, PyAny>) -> PyResult<()> {
        let lag_line = self.0.as_ref().expect("the node has not ended");
        lag_line.add(to_time(timestamp)?, to_time(wall_clock)?);
        Ok(())
    }

    /// Send what is left to the viewer. Waits for it no longer than a second.
    fn finish(&mut self) {
        self.0.take().expect("the node ends once").finish();
    }
}

/// The part of `raio_telemetry` that is written in Rust: the connection to the viewer.
#[pymodule]
fn _rs(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("DEFAULT_VIEWER_ADDRESS", DEFAULT_VIEWER_ADDRESS)?;
    module.add_class::<PyLagLine>()
}
