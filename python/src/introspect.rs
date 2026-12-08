//! What a running Python app tells tools about itself, and the `raio` command that asks.

use pyo3::prelude::*;
use raio::introspect::NodeProcess;

use crate::coordinator::{Coordinator, PyConnection};
use crate::diagram::{PyNode, to_diagram};

/// The API that a running app answers tools on, until `finish` or `close`.
#[pyclass(module = "raio")]
struct AppServer(Option<raio::introspect::AppServer>);

#[pymethods]
impl AppServer {
    /// Record that a node's process has exited, with this code; a negative code is a signal.
    fn node_exited(&self, node_id: usize, exit_code: i32) {
        if let Some(app_server) = &self.0 {
            app_server.node_exited(node_id, (exit_code >= 0).then_some(exit_code));
        }
    }

    /// Answer the requests to shut down, once every node process has exited, and stop serving.
    fn finish(&mut self) {
        if let Some(app_server) = self.0.take() {
            app_server.finish();
        }
    }

    /// Stop serving.
    fn close(&mut self) {
        self.0.take();
    }
}

/// Serve the API of this process's app: its coordinator, its nodes and connections, and the
/// process id of each node by the node's id. A request to shut down acts as ^C does. An app whose
/// API cannot be served still runs; it warns instead.
#[pyfunction]
fn serve_app(
    coordinator: &Coordinator,
    nodes: Vec<PyNode>,
    connections: Vec<PyConnection>,
    processes: Vec<(usize, u32)>,
) -> AppServer {
    let node_processes: Vec<_> = (processes.into_iter())
        .map(|(id, pid)| NodeProcess { id, pid })
        .collect();
    let diagram = to_diagram(nodes, connections);
    let coordinator_handle = coordinator.handle.clone();
    let app_server = raio::introspect::AppServer::start(
        &coordinator.endpoint,
        &node_processes,
        &diagram,
        move || coordinator_handle.shutdown_now(),
    );
    // Tools cannot see an app whose server failed to start, but the app runs the same.
    let app_server = app_server
        .inspect_err(|start_error| eprintln!("raio: cannot serve the app's API: {start_error}"));
    AppServer(app_server.ok())
}

/// Run the `raio` command with these arguments, the first naming the program; return its exit
/// status.
#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> i32 {
    py.detach(|| raio_cli::main(args))
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<AppServer>()?;
    module.add_function(wrap_pyfunction!(serve_app, module)?)?;
    module.add_function(wrap_pyfunction!(cli, module)?)
}
