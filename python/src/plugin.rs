//! Plugins written in Python: the core calls each hook of a plugin through the method of the
//! same name on the plugin's Python object.

use std::panic::resume_unwind;

use pyo3::call::PyCallArgs;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};
use raio::diagram::PortKind;
use raio::plugin::{Event, Plugin, PluginNode};
use raio::time::Time;

use crate::time::PyTime;

/// A node at its start, as the `on_start` method of a plugin gets it.
#[pyclass(name = "PluginNode", module = "raio")]
struct PyPluginNode {
    /// The name of the node, as a diagram shows it.
    #[pyo3(get)]
    name: String,
    /// The number of the node in its app, as a diagram shows it.
    #[pyo3(get)]
    node_id: usize,
    /// The address of the coordinator of the app, which every node of one run has.
    #[pyo3(get)]
    coordinator_endpoint: String,
    /// Whether the app runs in fast-forward mode, where the wall clock does not pace the node.
    #[pyo3(get)]
    is_fast_forward: bool,
    /// A `raio.PluginPort` for each port and action of the node, in the order of their
    /// positions.
    #[pyo3(get)]
    ports: Vec<Py<PyAny>>,
    /// The events that the plugin supplied.
    supplied_events: Option<Vec<Py<PyTuple>>>,
}

#[pymethods]
impl PyPluginNode {
    /// Supply every event of the node, in the order in which the node gets them.
    ///
    /// An event is a tuple of the name of its hook and the arguments of that hook, such as
    /// `("on_action", port, timestamp, value)`. The node then uses no connection into it,
    /// discards what its threads send to its actions, and does not run its spawned coroutines.
    fn supply_events(&mut self, events: Vec<Py<PyTuple>>) -> PyResult<()> {
        if self.supplied_events.is_some() {
            return Err(PyRuntimeError::new_err(
                "the plugin has already supplied the events of the node",
            ));
        }
        self.supplied_events = Some(events);
        Ok(())
    }
}

/// Read an event from the tuple that a plugin supplied for it.
fn to_event(event: &Bound<'_, PyTuple>) -> PyResult<Event> {
    let hook: String = event.get_item(0)?.extract()?;
    let arguments = event.get_slice(1, event.len());
    let time = |time: PyRef<'_, PyTime>| time.0;
    Ok(match hook.as_str() {
        "on_input" => {
            let (port, timestamp, value_timestamp, value) = arguments.extract()?;
            Event::Input {
                port,
                timestamp: time(timestamp),
                value_timestamp: time(value_timestamp),
                value,
            }
        }
        "on_action" => {
            let (port, timestamp, value) = arguments.extract()?;
            Event::Action {
                port,
                timestamp: time(timestamp),
                value,
            }
        }
        "on_close" => {
            let (port, timestamp) = arguments.extract()?;
            Event::Close {
                port,
                timestamp: time(timestamp),
            }
        }
        "on_result" => {
            let (spawn, timestamp, value) = arguments.extract()?;
            Event::Result {
                spawn,
                timestamp: time(timestamp),
                value,
            }
        }
        "on_shutdown" => {
            let (timestamp,) = arguments.extract()?;
            Event::Shutdown {
                timestamp: time(timestamp),
            }
        }
        hook => {
            let message = format!("`{hook}` is not a hook whose events a plugin supplies");
            return Err(PyValueError::new_err(message));
        }
    })
}

/// A plugin written in Python, as the core calls it.
pub(crate) struct PyPlugin {
    plugin: Py<PyAny>,
    /// The name that Python has for the node.
    node_name: String,
    /// The name that Python has for each port of the node, in the order of their positions.
    port_names: Vec<String>,
    /// Whether the class of the plugin has an `on_advance` of its own. The node moves to a
    /// timestamp without a call into Python for a plugin that has none.
    overrides_on_advance: bool,
}

impl PyPlugin {
    pub(crate) fn new(
        plugin: &Bound<'_, PyAny>,
        node_name: String,
        port_names: Vec<String>,
    ) -> PyResult<Self> {
        let plugin_class = plugin.py().import("raio._py.plugin")?.getattr("Plugin")?;
        let empty_on_advance = plugin_class.getattr("on_advance")?;
        let on_advance = plugin.get_type().getattr("on_advance")?;
        Ok(Self {
            plugin: plugin.clone().unbind(),
            node_name,
            port_names,
            overrides_on_advance: !on_advance.is(&empty_on_advance),
        })
    }

    /// Call the method of the plugin for a hook. An error that it raises stops the node:
    /// `run_node` raises it.
    fn call<'py>(
        &self,
        py: Python<'py>,
        hook: &str,
        arguments: impl PyCallArgs<'py>,
    ) -> Bound<'py, PyAny> {
        let returned = self.plugin.bind(py).call_method1(hook, arguments);
        returned.unwrap_or_else(|error| resume_unwind(Box::new(error)))
    }
}

impl Plugin for PyPlugin {
    fn name(&self) -> String {
        Python::attach(|py| {
            let name = self.plugin.bind(py).repr();
            name.map_or_else(|error| error.to_string(), |name| name.to_string())
        })
    }

    fn on_start(&mut self, node: &mut PluginNode) {
        let supplied_events = Python::attach(|py| {
            let plugin_port = py.import("raio._py.plugin")?.getattr("PluginPort")?;
            let ports = node.ports.iter().zip(&self.port_names).map(|(port, name)| {
                let kind = match port.kind {
                    PortKind::Input => "input",
                    PortKind::Output => "output",
                    PortKind::Action => "action",
                };
                let port = plugin_port.call1((name, kind, &port.serializers))?;
                Ok(port.unbind())
            });
            let plugin_node = PyPluginNode {
                name: self.node_name.clone(),
                node_id: node.node_id,
                coordinator_endpoint: node.coordinator_endpoint.clone(),
                is_fast_forward: node.is_fast_forward,
                ports: ports.collect::<PyResult<_>>()?,
                supplied_events: None,
            };
            let plugin_node = Py::new(py, plugin_node)?;
            self.call(py, "on_start", (&plugin_node,));
            let supplied_events = plugin_node.borrow_mut(py).supplied_events.take();
            let events = supplied_events.map(|events| {
                let events = events.iter().map(|event| to_event(event.bind(py)));
                events.collect::<PyResult<Vec<_>>>()
            });
            events.transpose()
        });
        let supplied_events =
            supplied_events.unwrap_or_else(|error| resume_unwind(Box::new(error)));
        if let Some(events) = supplied_events {
            node.supply_events(events);
        }
    }

    fn on_input(&mut self, port: usize, timestamp: Time, value_timestamp: Time, value: &[u8]) {
        Python::attach(|py| {
            let value = PyBytes::new(py, value);
            let times = (PyTime(timestamp), PyTime(value_timestamp));
            self.call(py, "on_input", (port, times.0, times.1, value));
        });
    }

    fn on_action(&mut self, port: usize, timestamp: Time, value: &[u8]) {
        Python::attach(|py| {
            let value = PyBytes::new(py, value);
            self.call(py, "on_action", (port, PyTime(timestamp), value));
        });
    }

    fn on_close(&mut self, port: usize, timestamp: Time) {
        Python::attach(|py| {
            self.call(py, "on_close", (port, PyTime(timestamp)));
        });
    }

    fn on_advance(&mut self, timestamp: Time, wall_clock: Time) {
        if !self.overrides_on_advance {
            return;
        }
        Python::attach(|py| {
            self.call(py, "on_advance", (PyTime(timestamp), PyTime(wall_clock)));
        });
    }

    fn on_result(&mut self, spawn: usize, timestamp: Time, value: &[u8]) {
        Python::attach(|py| {
            let value = PyBytes::new(py, value);
            self.call(py, "on_result", (spawn, PyTime(timestamp), value));
        });
    }

    fn on_shutdown(&mut self, timestamp: Time) {
        Python::attach(|py| {
            self.call(py, "on_shutdown", (PyTime(timestamp),));
        });
    }

    fn on_end(&mut self) {
        Python::attach(|py| {
            self.call(py, "on_end", ());
        });
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyPluginNode>()
}
