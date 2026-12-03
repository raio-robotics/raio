//! What a Python app tells tools about itself, and the `raio` command that reads it.

use std::path::PathBuf;

use pyo3::prelude::*;
use raio::introspect::{AppEntry, NodeProcess, Registry};

use crate::coordinator::PyConnection;
use crate::diagram::{PyNode, to_diagram};

/// Write the description of an app to a file, for a tool that set `RAIO_DESCRIBE`.
#[pyfunction]
fn describe(path: PathBuf, nodes: Vec<PyNode>, connections: Vec<PyConnection>) -> PyResult<()> {
    let diagram = to_diagram(nodes, connections);
    Ok(raio::introspect::write_description(path, &diagram)?)
}

/// An app's entry in the registry of running apps, until `close` or until it is collected.
#[pyclass(module = "raio")]
struct Registration(Option<raio::introspect::Registration>);

#[pymethods]
impl Registration {
    fn shutdown_requested(&mut self) -> bool {
        self.0
            .as_mut()
            .is_some_and(raio::introspect::Registration::shutdown_requested)
    }

    fn finish(&mut self) {
        if let Some(registration) = self.0.take() {
            registration.finish();
        }
    }

    fn close(&mut self) {
        self.0.take();
    }
}

/// List this process's app in the registry: its coordinator, and the process id of each node by
/// the node's id. An app that cannot register still runs; it warns instead.
#[pyfunction]
fn register_app(
    coordinator: &str,
    nodes: Vec<PyNode>,
    connections: Vec<PyConnection>,
    processes: Vec<(usize, u32)>,
) -> Registration {
    let processes = processes
        .into_iter()
        .map(|(id, pid)| NodeProcess { id, pid });
    let diagram = to_diagram(nodes, connections);
    let entry = AppEntry::new(coordinator, processes.collect(), &diagram);
    let registration = Registry::default().register(entry);
    let registration =
        registration.inspect_err(|e| eprintln!("raio: cannot register the app: {e}"));
    Registration(registration.ok())
}

/// Run the `raio` command with these arguments, the first naming the program; return its exit
/// status.
#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> i32 {
    py.detach(|| raio_cli::main(args))
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Registration>()?;
    module.add_function(wrap_pyfunction!(describe, module)?)?;
    module.add_function(wrap_pyfunction!(register_app, module)?)?;
    module.add_function(wrap_pyfunction!(cli, module)?)
}
