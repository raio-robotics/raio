//! Drawing an app, which the Python half describes and raio-rs lays out and draws.

use std::path::PathBuf;

use pyo3::prelude::*;
use raio::diagram::{Diagram, DiagramNode, DiagramTask};

use crate::coordinator::{PyConnection, connection};
use crate::ports::port_kind;

/// A node as Python gives it: its name, the name and the kind of each of its ports in the
/// order of their positions, and its tasks and reactions. Each of these has its name, and a
/// reaction has the positions of its triggers, where a task has `None`.
pub(crate) type PyNode = (
    String,
    Vec<(String, String)>,
    Vec<(String, Option<Vec<usize>>)>,
);

/// Draw the nodes and connections of an app to an SVG file.
#[pyfunction]
fn diagram(path: PathBuf, nodes: Vec<PyNode>, connections: Vec<PyConnection>) -> PyResult<()> {
    Ok(to_diagram(nodes, connections).write(path)?)
}

/// The diagram of the nodes and connections that Python describes.
pub(crate) fn to_diagram(nodes: Vec<PyNode>, connections: Vec<PyConnection>) -> Diagram {
    let nodes = nodes.into_iter().map(|(name, ports, tasks)| {
        let ports = ports.into_iter();
        DiagramNode {
            name,
            ports: ports.map(|(name, kind)| (name, port_kind(&kind))).collect(),
            tasks: tasks
                .into_iter()
                .map(|(name, triggers)| DiagramTask { name, triggers })
                .collect(),
        }
    });
    Diagram {
        nodes: nodes.collect(),
        connections: connections.into_iter().map(connection).collect(),
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(diagram, module)?)
}
