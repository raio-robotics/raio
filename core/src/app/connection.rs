//! Connections between nodes: a node registers its ports, and then each output sends one frame
//! per timestamp to every input that it feeds.

use std::collections::HashMap;
use std::rc::Rc;

use futures::channel::mpsc::unbounded;
use futures::future::join_all;

use super::port::{InputChannel, OutputChannel};
use super::setting::PortSetting;
use crate::coordinator::Link;
use crate::messages::{Downstream, Frame, InputInfo, OutputInfo, RegisterNode, Reply, Upstream};
use crate::node::NodeScheduler;
use crate::runtime::BoxFuture;
use crate::serializer::Serializer;
use crate::serializer::bincode::BincodeSerializer;
use crate::time::Time;

/// Returns the task that receives an input's frames, once the input knows what feeds it.
pub(crate) type Receive = Box<dyn FnOnce(Upstream) -> BoxFuture<()>>;

/// An input port whose payload type is hidden from the node's wiring.
pub(crate) trait AnyInput {
    /// Listen with the port's transport; return its description and what receives its frames.
    fn listen(self: Rc<Self>, scheduler: Rc<NodeScheduler>) -> BoxFuture<(InputInfo, Receive)>;
}

/// An output port whose payload type is hidden from the node's wiring.
pub(crate) trait AnyOutput {
    fn describe(&self) -> OutputInfo;
    /// Attach a sender for one downstream input and return the task that sends its frames.
    fn connect_to(self: Rc<Self>, downstream: Downstream) -> BoxFuture<()>;
}

/// Build the frame that one connection carries for a timestamp, at the receiver's times.
fn make_frame<T>(
    serializer: &dyn Serializer<T>,
    delay: Time,
    timestamp: Time,
    ent: Time,
    physical: bool,
    value: Option<&T>,
) -> Frame {
    Frame {
        timestamp: timestamp.delayed_by(delay),
        ent: ent.delayed_by(delay),
        physical,
        value: value.map(|value| serializer.serialize(value)),
    }
}

/// Queue the frame's value and update the input's ENT. A physical connection keeps neither of
/// the frame's times; any other connection keeps both. `port` is the position of the input.
fn deliver<T>(
    serializer: &dyn Serializer<T>,
    channel: &InputChannel<T>,
    port: usize,
    scheduler: &NodeScheduler,
    upstream: Upstream,
    message: Frame,
) {
    if let Some(bytes) = message.value {
        let value = serializer.deserialize(&bytes);
        let (timestamp, value_timestamp) = if upstream.physical {
            // The value gets its timestamp from this node's clock, as an action's does.
            let timestamp = channel.push_physical(scheduler.mint_physical_timestamp(), value);
            (timestamp, timestamp)
        } else {
            let timestamp = channel.push(message.timestamp, value, message.physical);
            (timestamp, message.timestamp)
        };
        scheduler.call_plugins(|plugin| plugin.on_input(port, timestamp, value_timestamp, &bytes));
    }
    if !upstream.physical {
        channel.update_remote_ent(message.ent);
    }
}

/// An input port is its channel, which takes the frames, and its setting.
impl<T: 'static> AnyInput for (Rc<InputChannel<T>>, Rc<PortSetting<T>>) {
    fn listen(self: Rc<Self>, scheduler: Rc<NodeScheduler>) -> BoxFuture<(InputInfo, Receive)> {
        Box::pin(async move {
            let (channel, setting) = (self.0.clone(), &self.1);
            let (serializer_name, serializer) = setting.serializers.first();
            let (transport_name, transport) = setting.transports.first();
            let (endpoint, accept) = transport.listen().await;
            let info = InputInfo {
                id: setting.id.port_id,
                serializer: serializer_name,
                transport: transport_name,
                endpoint,
            };
            let port = setting.id.port_id;
            let receive: Receive = Box::new(move |upstream| {
                if scheduler.supplied_events.borrow().is_some() {
                    // A plugin supplies the values of the input: the node does not wait for
                    // the sender, and drops what the sender sends.
                    channel.update_remote_ent(Time::FOREVER);
                    return accept(Box::new(|_| {}));
                }
                // The input can go this far before its sender's first frame.
                channel.update_remote_ent(upstream.ent);
                channel.maxwait.set(upstream.maxwait);
                Box::pin(async move {
                    let input = channel.clone();
                    let node_scheduler = scheduler.clone();
                    accept(Box::new(move |bytes| {
                        let message: Frame = BincodeSerializer.deserialize(&bytes);
                        deliver(
                            &*serializer,
                            &input,
                            port,
                            &node_scheduler,
                            upstream,
                            message,
                        );
                    }))
                    .await;
                    channel.close(port, &scheduler);
                })
            });
            (info, receive)
        })
    }
}

impl<T: 'static> AnyOutput for OutputChannel<T> {
    fn describe(&self) -> OutputInfo {
        self.setting.describe()
    }

    fn connect_to(self: Rc<Self>, downstream: Downstream) -> BoxFuture<()> {
        let Downstream { input, delay } = downstream;
        let serializer = self.setting.serializers.get(&input.serializer);
        let transport = self.setting.transports.get(&input.transport);
        let (frames, queued) = unbounded::<Vec<u8>>();
        self.senders
            .borrow_mut()
            .push(Box::new(move |timestamp, ent, physical, value| {
                let message = make_frame(&*serializer, delay, timestamp, ent, physical, value);
                frames
                    .unbounded_send(BincodeSerializer.serialize(&message))
                    .unwrap();
            }));
        transport.send(input.endpoint, queued)
    }
}

/// Register the node's ports and return the task that transfers frames over all connections,
/// or `None` if the app does not start.
pub(crate) async fn connect_node(
    scheduler: Rc<NodeScheduler>,
    mut link: Link,
    inputs: Vec<Rc<dyn AnyInput>>,
    outputs: Vec<Rc<dyn AnyOutput>>,
) -> Option<BoxFuture<()>> {
    let mut registration = RegisterNode {
        inputs: Vec::new(),
        outputs: Vec::new(),
    };
    let mut receives = Vec::new();
    for input in inputs {
        let (info, receive) = input.listen(scheduler.clone()).await;
        receives.push((info.id, receive));
        registration.inputs.push(info);
    }
    let mut senders = HashMap::new();
    for output in outputs {
        let info = output.describe();
        senders.insert(info.id, output);
        registration.outputs.push(info);
    }

    let wiring = match link.register(&registration).await {
        Reply::Wired(wiring) => wiring,
        Reply::Refused(refusal) => panic!("node {}: {refusal}", link.node_id),
        Reply::Cancelled => return None,
    };
    // Every input has a connection, and learns of it before the node runs.
    let receives = receives.into_iter();
    let receives: Vec<_> = receives
        .map(|(id, receive)| receive(wiring.inputs[&id]))
        .collect();
    scheduler.start_clock();
    // The link stays open while the node runs; the node does not wait for it.
    scheduler
        .runtime
        .spawn_system_task(link.run(scheduler.clone()));

    let mut sends = Vec::new();
    for (id, downstreams) in wiring.outputs {
        for downstream in downstreams {
            sends.push(senders[&id].clone().connect_to(downstream));
        }
    }
    Some(Box::pin(async move {
        futures::join!(join_all(sends), join_all(receives));
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::EventSource;
    use crate::runtime::Runtime;
    use crate::time::{MS, S};

    /// Create a node at logical time 5s and an input channel for a connection to deliver to.
    fn node_at_5s() -> (Rc<NodeScheduler>, Rc<InputChannel<i64>>) {
        let scheduler = Rc::new(NodeScheduler::new(Rc::new(Runtime::new())));
        let channel = Rc::new(InputChannel::new());
        scheduler.add_source(channel.clone());
        scheduler.advance_to(5 * S);
        (scheduler, channel)
    }

    const LOGICAL_UPSTREAM: Upstream = Upstream {
        ent: Time::ZERO,
        maxwait: None,
        physical: false,
    };

    /// Deliver the frame of a connection with a delay of 10ms, which carries the value 7.
    fn receive(
        scheduler: &NodeScheduler,
        channel: &InputChannel<i64>,
        timestamp: Time,
        ent: Time,
        physical: bool,
    ) {
        // The sender adds the connection's delay before the frame travels.
        let message = make_frame(
            &BincodeSerializer,
            10 * MS,
            timestamp,
            ent,
            physical,
            Some(&7),
        );
        deliver(
            &BincodeSerializer,
            channel,
            0,
            scheduler,
            LOGICAL_UPSTREAM,
            message,
        );
    }

    /// The timestamp of the latest value that a channel delivered.
    fn latest_timestamp(channel: &InputChannel<i64>) -> Time {
        channel.latest().unwrap().1
    }

    #[test]
    fn a_value_has_the_timestamp_at_which_it_was_sent_plus_the_delay() {
        let (scheduler, channel) = node_at_5s();
        receive(&scheduler, &channel, 7 * S, 8 * S, false);
        assert_eq!(channel.next_event_timestamp(), Some(7 * S + 10 * MS));
        assert_eq!(channel.ent(), 7 * S + 10 * MS);
        scheduler.advance_to(7 * S + 10 * MS);
        assert_eq!(latest_timestamp(&channel), 7 * S + 10 * MS);
        assert_eq!(channel.ent(), 8 * S + 10 * MS); // The delay moves the promise too.
    }

    #[test]
    fn a_value_sent_at_a_physical_timestamp_has_that_timestamp_plus_the_delay() {
        let (scheduler, channel) = node_at_5s();
        receive(&scheduler, &channel, 7 * S, 20 * S, true);
        assert_eq!(channel.next_event_timestamp(), Some(7 * S + 10 * MS));
        scheduler.advance_to(7 * S + 10 * MS);
        assert_eq!(latest_timestamp(&channel), 7 * S + 10 * MS);
        assert!(scheduler.is_physical.get());
    }

    #[test]
    fn a_late_value_sent_at_a_physical_timestamp_keeps_that_timestamp_plus_the_delay() {
        let (scheduler, channel) = node_at_5s();
        // The connection has no maxwait, and this node is past the sender's timestamp plus the
        // delay.
        receive(&scheduler, &channel, 1 * S, 6 * S, true);
        let after_now = (5 * S).next_microstep();
        assert_eq!(channel.next_event_timestamp(), Some(after_now));
        // A physical value does not lower the promise.
        assert_eq!(channel.ent(), 6 * S + 10 * MS);
        scheduler.advance_to(after_now);
        assert_eq!(latest_timestamp(&channel), 1 * S + 10 * MS);
    }

    #[test]
    fn a_delay_keeps_the_microstep_of_the_timestamp_and_of_the_promise() {
        let sent_at = (7 * S).next_microstep();
        let ent = sent_at.next_microstep();
        let message = make_frame(&BincodeSerializer, 10 * MS, sent_at, ent, false, Some(&7));
        assert_eq!(message.timestamp.to_string(), "(7010ms, 1)");
        assert_eq!(message.ent.to_string(), "(7010ms, 2)");
    }

    #[test]
    fn values_sent_at_two_timestamps_of_one_nanosecond_arrive_at_two_timestamps_over_a_delay() {
        let (scheduler, channel) = node_at_5s();
        let first = (7 * S).next_microstep();
        let second = first.next_microstep();
        receive(&scheduler, &channel, first, second, false);
        receive(&scheduler, &channel, second, 8 * S, false);
        for sent_at in [first, second] {
            let arrives_at = sent_at.delayed_by(10 * MS);
            assert_eq!(channel.next_event_timestamp(), Some(arrives_at));
            scheduler.advance_to(arrives_at);
            assert_eq!(latest_timestamp(&channel), arrives_at);
        }
    }

    #[test]
    fn a_physical_connection_stamps_a_value_with_the_receivers_clock() {
        let (scheduler, channel) = node_at_5s();
        let upstream = Upstream {
            ent: Time::FOREVER,
            maxwait: None,
            physical: true,
        };
        channel.update_remote_ent(upstream.ent);
        // The sender is at 7s and promises nothing before 8s.
        let message = make_frame(
            &BincodeSerializer,
            Time::ZERO,
            7 * S,
            8 * S,
            false,
            Some(&7),
        );
        deliver(
            &BincodeSerializer,
            &channel,
            0,
            &scheduler,
            upstream,
            message,
        );
        // This node is ahead of the wall clock, so its clock gives the timestamp after its own.
        let after_now = (5 * S).next_microstep();
        assert_eq!(channel.next_event_timestamp(), Some(after_now));
        assert_eq!(channel.ent(), Time::FOREVER); // The input still holds nothing back.
        scheduler.advance_to(after_now);
        assert_eq!(latest_timestamp(&channel), after_now); // The value has a new timestamp.
        assert!(scheduler.is_physical.get());
    }

    #[test]
    fn a_connection_delivers_in_the_order_it_was_sent() {
        let (scheduler, channel) = node_at_5s();
        // A late value is handled at (5s, 1).
        receive(&scheduler, &channel, 1 * S, 6 * S, true);
        // The next late value follows at (5s, 2).
        receive(&scheduler, &channel, 2 * S, 6 * S, true);
        // The value that is not late follows both.
        receive(&scheduler, &channel, 6 * S, 20 * S, false);
        let after_now = (5 * S).next_microstep();
        for expected in [after_now, after_now.next_microstep(), 6 * S + 10 * MS] {
            assert_eq!(channel.next_event_timestamp(), Some(expected));
            channel.wake_wakers(expected);
        }
        assert_eq!(channel.next_event_timestamp(), None);
    }
}
