//! What the plugins of a node get at its start: the description of its ports, and, for a plugin
//! that supplies the events of the node, a place for each event.

use std::rc::Rc;

use super::port::{InputChannel, OutputChannel};
use crate::coordinator::Link;
use crate::diagram::PortKind;
use crate::node::{ExecutionMode, NodeScheduler, SuppliedEvents};
use crate::plugin::{Event, PluginNode, PluginPort};
use crate::serializer::Serializer;
use crate::time::Time;

/// A port or an action whose payload type is hidden from the plugins.
pub(crate) trait AnyPort {
    /// The names of the port's serializers.
    fn serializers(&self) -> Vec<String>;

    /// Queue a supplied value at `timestamp`. The value was sent for `value_timestamp`.
    fn queue(&self, _timestamp: Time, _value_timestamp: Time, _value: &[u8]) {
        panic!("a plugin supplied a value for an output port");
    }

    /// Close the port at `timestamp`.
    fn close_at(&self, _timestamp: Time) {
        panic!("a plugin supplied the closing of an output port");
    }
}

impl<T> AnyPort for OutputChannel<T> {
    fn serializers(&self) -> Vec<String> {
        self.setting.serializers.names()
    }
}

/// An input port or an action, which a plugin can supply with values.
pub(crate) struct SuppliedChannel<T> {
    pub(crate) channel: Rc<InputChannel<T>>,
    /// Returns the name of the port's serializer and the serializer. An input can get another
    /// serializer until its node starts.
    pub(crate) serializer: Box<dyn Fn() -> (String, Rc<dyn Serializer<T>>)>,
}

impl<T: 'static> AnyPort for SuppliedChannel<T> {
    fn serializers(&self) -> Vec<String> {
        vec![(self.serializer)().0]
    }

    fn queue(&self, timestamp: Time, value_timestamp: Time, value: &[u8]) {
        let value = (self.serializer)().1.deserialize(value);
        // A supplied timestamp does not come from the wall clock.
        self.channel
            .queue_at(timestamp, value_timestamp, value, false);
    }

    fn close_at(&self, timestamp: Time) {
        // A supplied timestamp does not come from the wall clock.
        self.channel.close_at(timestamp, false);
    }
}

/// Run the `on_start` hook of each plugin. If a plugin supplies the events of the node, put
/// each event where the node finds it at its timestamp, and tell the plugins of it.
pub(crate) fn start_plugins(
    scheduler: &NodeScheduler,
    name: &str,
    link: &Link,
    ports: &[(String, PortKind)],
    any_ports: &[Rc<dyn AnyPort>],
) {
    let ports = ports
        .iter()
        .zip(any_ports)
        .map(|((name, kind), any_port)| PluginPort {
            name: name.clone(),
            kind: *kind,
            serializers: any_port.serializers(),
        });
    let mut plugin_node = PluginNode {
        name: name.to_string(),
        node_id: link.node_id,
        coordinator_endpoint: link.coordinator_endpoint.clone(),
        is_fast_forward: scheduler.execution_mode.get() == ExecutionMode::FastForward,
        ports: ports.collect(),
        plugin_name: String::new(),
        supplied_events: None,
    };
    for plugin in scheduler.plugins.borrow_mut().iter_mut() {
        plugin_node.plugin_name = plugin.name();
        plugin.on_start(&mut plugin_node);
    }
    let Some((_, events)) = plugin_node.supplied_events else {
        return;
    };
    let mut supplied_events = SuppliedEvents::default();
    for event in events {
        scheduler.call_plugins(|plugin| event.notify(plugin));
        match event {
            Event::Input {
                port,
                timestamp,
                value_timestamp,
                value,
            } => any_ports[port].queue(timestamp, value_timestamp, &value),
            Event::Action {
                port,
                timestamp,
                value,
            } => any_ports[port].queue(timestamp, timestamp, &value),
            Event::Close { port, timestamp } => any_ports[port].close_at(timestamp),
            Event::Result {
                spawn,
                timestamp,
                value,
            } => {
                supplied_events.results.insert(spawn, (timestamp, value));
            }
            Event::Shutdown { timestamp } => supplied_events.shutdown_timestamp = Some(timestamp),
        }
    }
    *scheduler.supplied_events.borrow_mut() = Some(supplied_events);
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::app::InputPort;
    use crate::serializer::bincode::BincodeSerializer;
    use crate::time::S;

    /// What a task saw of a port: each value with the timestamp that it was sent for and the
    /// timestamp of the node, and the timestamp at which the port closed.
    type Seen = Rc<RefCell<(Vec<(i64, Time, Time)>, Option<Time>)>>;

    /// Create a port whose events are supplied through the returned channel, and a task that
    /// reads the port to its end.
    fn supplied_port(scheduler: &Rc<NodeScheduler>) -> (SuppliedChannel<i64>, Seen) {
        let (port, channel) = InputPort::local(scheduler);
        let serializer: Rc<dyn Serializer<i64>> = Rc::new(BincodeSerializer);
        let supplied_channel = SuppliedChannel {
            channel,
            serializer: Box::new(move || ("bincode".to_string(), serializer.clone())),
        };
        let seen = Seen::default();
        let (out, node_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.spawn_user_task(async move {
            while let Some((value, sent_for)) = port.wait().await {
                let value = (*value, sent_for, node_scheduler.now());
                out.borrow_mut().0.push(value);
            }
            out.borrow_mut().1 = Some(node_scheduler.now());
        });
        (supplied_channel, seen)
    }

    #[test]
    fn a_supplied_port_gives_each_value_and_closes_at_the_supplied_timestamps() {
        let scheduler = NodeScheduler::fast_forward();
        let (supplied_channel, seen) = supplied_port(&scheduler);
        supplied_channel.channel.update_remote_ent(Time::FOREVER);
        let seven = BincodeSerializer.serialize(&7_i64);
        supplied_channel.queue((2 * S).next_microstep(), 1 * S, &seven);
        supplied_channel.close_at(3 * S);
        scheduler.run_until_idle();
        let values = vec![(7, 1 * S, (2 * S).next_microstep())];
        assert_eq!(*seen.borrow(), (values, Some(3 * S)));
    }
}
