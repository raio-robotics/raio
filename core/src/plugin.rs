//! The interface of a plugin. A node calls the hooks of its plugins at the places where an event
//! enters it. A plugin observes the events, as a recorder does, or supplies them in place of
//! the node's connections, threads and spawned futures, as a replayer does.

use serde::{Deserialize, Serialize};

use crate::diagram::PortKind;
use crate::node::NodeId;
use crate::runtime::TaskId;
use crate::time::Time;

/// A plugin of a node, which `CreatedNode::plugin` adds. It implements the hooks that it uses.
///
/// A port is named by its position among the ports and actions of the node. A value is the
/// bytes that the serializer of its port made: the serializer of the connection for an input,
/// and the default serializer of the type for an action and for a result.
///
/// The hook of an event is called when the event arrives, before the node handles it. A node
/// that has finished or shut down has no further event. A hook stops the node by a panic.
pub trait Plugin {
    /// The name by which a message names the plugin.
    fn name(&self) -> String {
        std::any::type_name::<Self>().to_string()
    }

    /// The node starts: it has its ports and is not yet connected.
    fn on_start(&mut self, _node: &mut PluginNode) {}

    /// A value arrived on an input port. The node handles it at `timestamp`. The value was sent
    /// for `value_timestamp`, which is earlier than `timestamp` if the value is late.
    fn on_input(&mut self, _port: usize, _timestamp: Time, _value_timestamp: Time, _value: &[u8]) {}

    /// A value arrived on an action. The node handles it at `timestamp`.
    fn on_action(&mut self, _port: usize, _timestamp: Time, _value: &[u8]) {}

    /// The closing of an input port or of an action arrived. The node handles it at `timestamp`:
    /// the time of its wall clock, or one microstep after the last value of the port that still
    /// waits, if that is later. The tasks that wait for the port resume there, and the port is
    /// closed from then on.
    fn on_close(&mut self, _port: usize, _timestamp: Time) {}

    /// The node moves to `timestamp`, which it handles next. `wall_clock` is the time of the
    /// node's wall clock at that moment: the node is `wall_clock - timestamp` behind.
    fn on_advance(&mut self, _timestamp: Time, _wall_clock: Time) {}

    /// A future of another runtime woke a task, which resumes at `timestamp`.
    fn on_foreign_wake(&mut self, _task: TaskId, _timestamp: Time) {}

    /// The result of a spawned future arrived. `spawn` counts the calls of `Node::spawn` from
    /// zero. The node handles the result at `timestamp`.
    fn on_result(&mut self, _spawn: usize, _timestamp: Time, _value: &[u8]) {}

    /// The node shuts down at `timestamp`, with its app or on an interrupt. A node that finished
    /// on its own before does not shut down again.
    fn on_shutdown(&mut self, _timestamp: Time) {}

    /// The run of the node has ended.
    fn on_end(&mut self) {}
}

/// An event of a node, as the hook of the same name gets it. `Value` holds the bytes of a
/// value: a plugin supplies events that own them, and can write an event that borrows them from
/// its hook. Both have the same serialized form.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[cfg_attr(
    feature = "serde_bytes",
    serde(bound(
        serialize = "Value: serde_bytes::Serialize",
        deserialize = "Value: serde_bytes::Deserialize<'de>"
    ))
)]
pub enum Event<Value = Vec<u8>> {
    Input {
        port: usize,
        timestamp: Time,
        value_timestamp: Time,
        #[cfg_attr(feature = "serde_bytes", serde(with = "serde_bytes"))]
        value: Value,
    },
    Action {
        port: usize,
        timestamp: Time,
        #[cfg_attr(feature = "serde_bytes", serde(with = "serde_bytes"))]
        value: Value,
    },
    Close {
        port: usize,
        timestamp: Time,
    },
    Result {
        spawn: usize,
        timestamp: Time,
        #[cfg_attr(feature = "serde_bytes", serde(with = "serde_bytes"))]
        value: Value,
    },
    Shutdown {
        timestamp: Time,
    },
}

impl Event {
    /// Call the hook of the event.
    pub fn notify(&self, plugin: &mut dyn Plugin) {
        match self {
            Event::Input {
                port,
                timestamp,
                value_timestamp,
                value,
            } => plugin.on_input(*port, *timestamp, *value_timestamp, value),
            Event::Action {
                port,
                timestamp,
                value,
            } => plugin.on_action(*port, *timestamp, value),
            Event::Close { port, timestamp } => plugin.on_close(*port, *timestamp),
            Event::Result {
                spawn,
                timestamp,
                value,
            } => plugin.on_result(*spawn, *timestamp, value),
            Event::Shutdown { timestamp } => plugin.on_shutdown(*timestamp),
        }
    }
}

/// A port or an action of a node, as a plugin sees it.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct PluginPort {
    /// The field of the node that holds the port, or the position of a port that no field holds.
    pub name: String,
    pub kind: PortKind,
    /// The names of the serializers of the port. An input and an action have one.
    pub serializers: Vec<String>,
}

/// A node at its start, as `Plugin::on_start` gets it.
pub struct PluginNode {
    /// The name of the node, as a diagram shows it.
    pub name: String,
    /// The number of the node in its app, as a diagram shows it.
    pub node_id: NodeId,
    /// The address of the coordinator of the app, which every node of one run has.
    pub coordinator_endpoint: String,
    /// Whether the node runs in fast-forward mode, where the wall clock does not pace it.
    pub is_fast_forward: bool,
    /// The ports and actions of the node, in the order of their positions.
    pub ports: Vec<PluginPort>,
    /// The plugin whose `on_start` runs.
    pub(crate) plugin_name: String,
    /// The plugin that supplies the events of the node, and the events.
    pub(crate) supplied_events: Option<(String, Vec<Event>)>,
}

impl PluginNode {
    /// Supply every event of the node, in the order in which the node gets them. The node then
    /// uses no connection into it, discards what its threads send to its actions, and does not
    /// run its spawned futures.
    pub fn supply_events(&mut self, events: Vec<Event>) {
        if let Some((supplier_name, _)) = &self.supplied_events {
            panic!(
                "{supplier_name} and {} both supply the events of the node; a node takes one \
                 plugin that supplies events",
                self.plugin_name
            );
        }
        self.supplied_events = Some((self.plugin_name.clone(), events));
    }
}
