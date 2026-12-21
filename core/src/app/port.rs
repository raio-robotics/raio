//! Ports. A channel holds the values of a port, which the node's scheduler and the port's
//! connections share; the port itself is the handle that the node's tasks hold.

use std::cell::{Cell, Ref, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use super::reaction::Trigger;
use super::setting::PortSetting;
use crate::node::{EventSink, EventSource, NodeScheduler};
use crate::runtime::{Runtime, TaskId, WakeKind};
use crate::serializer::Serializer;
use crate::time::Time;
use crate::transport::Transport;

/// A value that an input channel holds.
struct InputValue<T> {
    value: T,
    /// The timestamp that the value was sent for. The node handles a late value at a later
    /// timestamp.
    timestamp: Time,
    /// The value follows from a physical event, so no promise covers it.
    is_physical: bool,
}

/// Buffers incoming values until the scheduler delivers their timestamps. An input port has one,
/// which its connection feeds, and an action has one, which the threads of its program feed.
pub(crate) struct InputChannel<T> {
    /// The values still to deliver, by the timestamp at which the node handles each.
    queue: RefCell<BTreeMap<Time, InputValue<T>>>,
    /// The last delivered value and the timestamp at which the node handled it.
    latest: RefCell<Option<(Time, InputValue<T>)>>,
    /// The waker of each task that waits for a value. The tasks wake in the order they were
    /// spawned.
    waiters: RefCell<BTreeMap<TaskId, Waker>>,
    /// The promise of the sender: it sends no value for an earlier timestamp.
    pub(crate) remote_ent: Cell<Time>,
    /// How long the node waits on the wall clock for the connection's sender before it handles
    /// a timestamp without it; `None` is without limit.
    pub(crate) maxwait: Cell<Option<Time>>,
    /// The timestamp that the connection sent its last value for.
    last_sent_timestamp: Cell<Time>,
    /// The last timestamp at which the node delivered the channel's values: a value is late when
    /// it was sent for this timestamp or an earlier one. `NEVER` on the channel of a result
    /// until the first delivery after the call.
    pub(crate) handled_timestamp: Cell<Time>,
    /// The closing of the channel, from its arrival until the node handles it: its timestamp,
    /// which follows every queued value, and whether the timestamp comes from the wall clock.
    closing: Cell<Option<(Time, bool)>>,
    /// Whether the node has handled the closing, and before it every value.
    pub(crate) closed: Cell<bool>,
}

impl<T> InputChannel<T> {
    pub(crate) fn new() -> Self {
        Self {
            queue: RefCell::new(BTreeMap::new()),
            latest: RefCell::new(None),
            waiters: RefCell::new(BTreeMap::new()),
            remote_ent: Cell::new(Time::ZERO),
            maxwait: Cell::new(None),
            last_sent_timestamp: Cell::new(Time::NEVER),
            handled_timestamp: Cell::new(Time::ZERO),
            closing: Cell::new(None),
            closed: Cell::new(false),
        }
    }

    /// The timestamp at which the node handled the latest value.
    fn latest_handling_timestamp(&self) -> Time {
        self.latest
            .borrow()
            .as_ref()
            .map_or(Time::NEVER, |(handling_timestamp, _)| *handling_timestamp)
    }

    /// Queue a value that the connection sent for `timestamp`; `is_physical` tells that the
    /// sender's timestamp followed from a physical event.
    ///
    /// The node handles the value at `timestamp`, or one microstep after its current timestamp
    /// if the value is late. Return the timestamp at which the value is queued.
    pub(crate) fn push(&self, timestamp: Time, value: T, is_physical: bool) -> Time {
        assert!(
            is_physical || timestamp >= self.remote_ent.get(),
            "connection broke its ENT promise: {timestamp} arrived after promising {}",
            self.remote_ent.get()
        );
        assert!(
            timestamp > self.last_sent_timestamp.get(),
            "connection delivered a value at {timestamp} behind one at {}",
            self.last_sent_timestamp.get()
        );
        self.last_sent_timestamp.set(timestamp);
        let handled_timestamp = self.handled_timestamp.get();
        // The node goes on without a sender only once the sender's maxwait is over.
        assert!(
            timestamp > handled_timestamp || is_physical || self.maxwait.get().is_some(),
            "the node handled {handled_timestamp} before a value for {timestamp} whose sender has \
             no maxwait"
        );
        let handling_timestamp = match timestamp > handled_timestamp {
            true => timestamp,
            // Every value that waits is late too, and was sent before this one.
            false => self
                .queue
                .borrow()
                .last_key_value()
                .map_or(handled_timestamp, |(last_queued, _)| *last_queued)
                .next_microstep(),
        };
        self.queue_at(handling_timestamp, timestamp, value, is_physical);
        handling_timestamp
    }

    /// Queue a value that was sent for `timestamp` at `handling_timestamp`. Each late value that
    /// waits at or after `handling_timestamp` moves one microstep on.
    pub(crate) fn queue_at(
        &self,
        mut handling_timestamp: Time,
        timestamp: Time,
        value: T,
        is_physical: bool,
    ) {
        let mut queue = self.queue.borrow_mut();
        let mut input_value = InputValue {
            value,
            timestamp,
            is_physical,
        };
        while let Some(late_value) = queue.insert(handling_timestamp, input_value) {
            handling_timestamp = handling_timestamp.next_microstep();
            input_value = late_value;
        }
    }

    /// The timestamp of a physical event that arrives at `timestamp`: a later one if needed to
    /// preserve arrival order.
    fn physical_arrival_timestamp(&self, timestamp: Time) -> Time {
        let queue = self.queue.borrow();
        let last_received = queue
            .last_key_value()
            .map_or_else(|| self.latest_handling_timestamp(), |(queued, _)| *queued);
        timestamp.max(last_received.next_microstep())
    }

    /// Queue a physical value, which gets `timestamp` on arrival; a later timestamp if needed to
    /// preserve arrival order. Return the timestamp at which the value is queued.
    pub(crate) fn push_physical(&self, timestamp: Time, value: T) -> Time {
        let timestamp = self.physical_arrival_timestamp(timestamp);
        let input_value = InputValue {
            value,
            timestamp,
            is_physical: true,
        };
        let taken = self.queue.borrow_mut().insert(timestamp, input_value);
        assert!(taken.is_none(), "two values at {timestamp}");
        timestamp
    }

    pub(crate) fn update_remote_ent(&self, promise: Time) {
        assert!(
            promise >= self.remote_ent.get(),
            "connection lowered its ENT promise from {} to {promise}",
            self.remote_ent.get()
        );
        self.remote_ent.set(promise);
    }

    /// Close the channel now that its sender has ended. `port` is the position of the channel's
    /// port.
    ///
    /// The closing is a physical event, as a value of an action is: it gets a timestamp from the
    /// wall clock on arrival, or one microstep after the last value that the channel holds if
    /// that is later, and the node handles it there.
    pub(crate) fn close(&self, port: usize, scheduler: &NodeScheduler) {
        let timestamp = self.physical_arrival_timestamp(scheduler.mint_physical_timestamp());
        self.close_at(timestamp, true);
        scheduler.call_plugins(|plugin| plugin.on_close(port, timestamp));
    }

    /// Close the channel at `timestamp`, which follows every value that the channel holds. The
    /// node handles the closing there: the tasks that wait for a value resume, and the channel
    /// is closed from then on. `is_physical` tells that the timestamp comes from the wall clock.
    pub(crate) fn close_at(&self, timestamp: Time, is_physical: bool) {
        let queue = self.queue.borrow();
        assert!(
            queue
                .last_key_value()
                .is_none_or(|(last_queued, _)| *last_queued < timestamp),
            "a channel closes at {timestamp}, which does not follow the values that it holds"
        );
        // The sender sends no further value, so the node does not wait for it.
        self.update_remote_ent(Time::FOREVER);
        self.closing.set(Some((timestamp, is_physical)));
    }

    /// The value that the node handles at the timestamp `now`, if any.
    pub(crate) fn get(&self, now: Time) -> Option<Ref<'_, T>> {
        (self.latest_handling_timestamp() == now)
            .then(|| self.latest().map(|(value, _)| value))
            .flatten()
    }

    /// The latest value delivered, and the timestamp that it was sent for.
    pub(crate) fn latest(&self) -> Option<(Ref<'_, T>, Time)> {
        let latest = Ref::filter_map(self.latest.borrow(), |latest| {
            latest.as_ref().map(|(_, input_value)| input_value)
        });
        latest.ok().map(|input_value| {
            let timestamp = input_value.timestamp;
            let value = Ref::map(input_value, |input_value| &input_value.value);
            (value, timestamp)
        })
    }

    /// Wait for a value that the node handles after `called_at`; return `None` once the channel
    /// has closed.
    pub(crate) fn wait(
        &self,
        called_at: Time,
    ) -> impl Future<Output = Option<(Ref<'_, T>, Time)>> + Unpin {
        assert!(
            self.latest_handling_timestamp() <= called_at,
            "latest timestamp is in the future"
        );
        std::future::poll_fn(move |cx| self.poll_wait(called_at, cx))
    }

    /// Poll for a value that the node handles after `called_at`, as `wait` does.
    pub(crate) fn poll_wait(
        &self,
        called_at: Time,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Ref<'_, T>, Time)>> {
        if self.latest_handling_timestamp() > called_at {
            return Poll::Ready(self.latest());
        };
        if self.closed.get() {
            return Poll::Ready(None);
        };
        let waiter = Runtime::waker(cx, WakeKind::Resume);
        let mut waiters = self.waiters.borrow_mut();
        waiters.insert(Runtime::current_task(cx), waiter);
        Poll::Pending
    }
}

impl<T> EventSource for InputChannel<T> {
    fn ent(&self) -> Time {
        // ENT is the earliest of the first queued logical value, a closing that is logical, and
        // the next value to arrive.
        let queue = self.queue.borrow();
        let first_logical_value = queue.iter().find(|(_, value)| !value.is_physical);
        let logical_closing = self.closing.get().filter(|(_, is_physical)| !is_physical);
        first_logical_value
            .map_or(Time::FOREVER, |(handling_timestamp, _)| *handling_timestamp)
            .min(logical_closing.map_or(Time::FOREVER, |(timestamp, _)| timestamp))
            .min(self.earliest_arrival())
    }

    fn next_event_timestamp(&self) -> Option<Time> {
        let queue = self.queue.borrow();
        let first_queued = queue.first_key_value();
        first_queued
            .map(|(first_queued, _)| *first_queued)
            .or(self.closing.get().map(|(timestamp, _)| timestamp))
    }

    fn earliest_arrival(&self) -> Time {
        // A value that the sender sends for the handled timestamp or an earlier one is late, and
        // the node handles it after the handled timestamp.
        self.remote_ent
            .get()
            .max(self.handled_timestamp.get().next_microstep())
    }

    fn maxwait_at(&self, _timestamp: Time) -> Option<Time> {
        self.maxwait.get()
    }

    fn wake_wakers(&self, time: Time) -> bool {
        self.handled_timestamp.set(time);
        let mut is_physical = false;
        let mut delivered = false;
        {
            let mut queue = self.queue.borrow_mut();
            while queue
                .first_key_value()
                .is_some_and(|(handling_timestamp, _)| *handling_timestamp <= time)
            {
                let (handling_timestamp, input_value) = queue.pop_first().unwrap();
                is_physical |= input_value.is_physical;
                *self.latest.borrow_mut() = Some((handling_timestamp, input_value));
                delivered = true;
            }
        }
        let closing = self
            .closing
            .get()
            .filter(|(timestamp, _)| *timestamp <= time);
        if let Some((_, is_closing_physical)) = closing {
            self.closing.set(None);
            self.closed.set(true);
            is_physical |= is_closing_physical;
        }
        if delivered || closing.is_some() {
            for waiter in self.waiters.take().into_values() {
                waiter.wake();
            }
        }
        is_physical
    }
}

/// Lets user tasks read or await the values that a connection delivers.
pub struct InputPort<T> {
    pub(crate) channel: Rc<InputChannel<T>>,
    pub(crate) setting: Rc<PortSetting<T>>,
    pub(crate) scheduler: Rc<NodeScheduler>,
}

impl<T> InputPort<T> {
    /// Use this serializer in place of the port's default.
    pub fn set_serializer(&self, serializer: impl Serializer<T> + 'static) {
        let name = serializer.name().to_string();
        self.setting.serializers.set(name, Rc::new(serializer));
    }

    /// Use this transport in place of the port's default.
    pub fn set_transport(&self, transport: impl Transport + 'static) {
        let name = transport.name().to_string();
        self.setting.transports.set(name, Rc::new(transport));
    }

    /// The value delivered at the current timestamp, if any.
    pub fn get(&self) -> Option<Ref<'_, T>> {
        self.channel.get(self.scheduler.now())
    }

    /// The latest value delivered, and the timestamp that it was sent for. A late value has a
    /// timestamp before the one at which the node handles it.
    pub fn latest(&self) -> Option<(Ref<'_, T>, Time)> {
        self.channel.latest()
    }

    /// True once the input has closed: the node has handled every value, and after them the
    /// closing, which has a timestamp of its own.
    pub fn closed(&self) -> bool {
        self.channel.closed.get()
    }

    /// Wait for a value after this call's timestamp, and return it as `latest` does; return
    /// `None` once the input has closed.
    pub fn wait(&self) -> impl Future<Output = Option<(Ref<'_, T>, Time)>> + Unpin {
        self.channel.wait(self.scheduler.now())
    }

    /// Wait as `wait` does, for a reaction: true for a value, false once the input has closed.
    pub fn trigger(&self) -> Trigger<'_> {
        let wait = self.wait();
        Box::pin(async move { wait.await.is_some() })
    }
}

/// Sends one timestamp's frame, with its value if set, over one connection.
pub(crate) type OutputSender<T> = Box<dyn Fn(Time, Time, bool, Option<&T>)>;

/// Holds the current timestamp's output value and the callbacks that transmit its frame.
pub(crate) struct OutputChannel<T> {
    pub(crate) cell: RefCell<Option<T>>,
    pub(crate) senders: RefCell<Vec<OutputSender<T>>>,
    pub(crate) setting: PortSetting<T>,
}

impl<T> OutputChannel<T> {
    pub(crate) fn new(setting: PortSetting<T>) -> Self {
        Self {
            cell: RefCell::new(None),
            senders: RefCell::new(Vec::new()),
            setting,
        }
    }
}

impl<T> EventSink for OutputChannel<T> {
    fn send(&self, timestamp: Time, ent: Time, physical: bool) {
        // Every connection of the output sends the same value.
        let value = self.cell.borrow_mut().take();
        for sender in self.senders.borrow().iter() {
            sender(timestamp, ent, physical, value.as_ref());
        }
    }

    fn close(&self) {
        self.senders.borrow_mut().clear();
    }
}

/// Lets user tasks set the value sent when the current timestamp completes.
pub struct OutputPort<T> {
    pub(crate) channel: Rc<OutputChannel<T>>,
    pub(crate) scheduler: Rc<NodeScheduler>,
}

impl<T> OutputPort<T> {
    /// Use this serializer in place of the port's default.
    pub fn set_serializer(&self, serializer: impl Serializer<T> + 'static) {
        let name = serializer.name().to_string();
        let serializers = &self.channel.setting.serializers;
        serializers.set(name, Rc::new(serializer));
    }

    /// Have this serializer too, for the connections whose inputs use it.
    pub fn add_serializer(&self, serializer: impl Serializer<T> + 'static) {
        let name = serializer.name().to_string();
        let serializers = &self.channel.setting.serializers;
        serializers.add(name, Rc::new(serializer));
    }

    /// Use this transport in place of the port's default.
    pub fn set_transport(&self, transport: impl Transport + 'static) {
        let name = transport.name().to_string();
        let transports = &self.channel.setting.transports;
        transports.set(name, Rc::new(transport));
    }

    /// Set the value that the node sends when the current timestamp completes.
    pub fn set(&self, value: T) {
        assert!(
            !self.scheduler.timestamp_complete(),
            "output set at {}, a timestamp the node already completed; \
             timestamp 0 completes at startup, so wait first",
            self.scheduler.now()
        );
        *self.channel.cell.borrow_mut() = Some(value);
    }

    /// Clear the value set at the current timestamp.
    pub fn reset(&self) {
        *self.channel.cell.borrow_mut() = None;
    }
}

#[cfg(test)]
impl InputPort<i64> {
    /// Create an input that a test feeds through the returned channel.
    pub(crate) fn local(scheduler: &Rc<NodeScheduler>) -> (Self, Rc<InputChannel<i64>>) {
        let channel = Rc::new(InputChannel::new());
        scheduler.add_source(channel.clone());
        let id = crate::coordinator::PortId {
            node_id: 1,
            port_id: 0,
        };
        let port = InputPort {
            channel: channel.clone(),
            setting: Rc::new(PortSetting::new(id)),
            scheduler: scheduler.clone(),
        };
        (port, channel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::Builder;
    use crate::serializer::tests::Decimal;
    use crate::time::{NS, S};
    use crate::transport::tests::Loopback;

    fn channel() -> InputChannel<i64> {
        InputChannel::new()
    }

    /// A channel whose sender has a maxwait, so that the node may go on without the sender.
    fn late_channel() -> InputChannel<i64> {
        let channel = channel();
        channel.maxwait.set(Some(Time::ZERO));
        channel
    }

    #[test]
    fn ent_folds_head_and_remote_bound() {
        let ch = channel();
        // The node is at timestamp zero, so it would handle a value for that timestamp late.
        assert_eq!(ch.ent(), Time::ZERO.next_microstep());

        ch.update_remote_ent(1 * S);
        assert_eq!(ch.ent(), 1 * S);

        ch.push(2 * S, 42, false);
        // The upstream may still send a logical value before the queued value.
        assert_eq!(ch.ent(), 1 * S);

        ch.update_remote_ent(5 * S);
        assert_eq!(ch.ent(), 2 * S); // The first queued value now determines ENT.
    }

    /// The latest value that a channel delivered, and the timestamp that it was sent for.
    fn latest(ch: &InputChannel<i64>) -> Option<(i64, Time)> {
        ch.latest().map(|(value, timestamp)| (*value, timestamp))
    }

    #[test]
    fn latch_folds_timestamps_up_to_time() {
        let ch = channel();
        ch.push(1 * S, 1, false);
        ch.push(2 * S, 2, false);
        ch.push(3 * S, 3, false);

        ch.wake_wakers(2 * S);
        // The latest value through 2s is retained.
        assert_eq!(latest(&ch), Some((2, 2 * S)));
        assert_eq!(ch.queue.borrow().len(), 1); // The 3s value remains queued.

        ch.wake_wakers(2 * S); // Repeating delivery at the same timestamp has no effect.
        assert_eq!(latest(&ch), Some((2, 2 * S)));
    }

    #[test]
    #[should_panic(expected = "broke its ENT promise")]
    fn a_push_before_the_promise_is_a_connection_bug() {
        let ch = channel();
        ch.update_remote_ent(2 * S);
        ch.push(1 * S, 2, false);
    }

    #[test]
    #[should_panic(expected = "behind one at")]
    fn a_value_sent_for_no_later_timestamp_than_the_one_before_it_is_a_connection_bug() {
        let ch = channel();
        ch.push(3 * S, 1, false);
        ch.push(3 * S, 2, false);
    }

    #[test]
    fn a_physical_value_never_overtakes_an_earlier_one() {
        let ch = channel();
        ch.push_physical(5 * S, 50);
        // Arrival order moves this physical value past the earlier 5s value.
        ch.push_physical(3 * S, 30);

        ch.wake_wakers(5 * S);
        assert_eq!(latest(&ch), Some((50, 5 * S)));
        ch.wake_wakers((5 * S).next_microstep());
        // The value has the timestamp at which the node handles it.
        assert_eq!(latest(&ch), Some((30, (5 * S).next_microstep())));
    }

    #[test]
    fn a_physical_value_at_a_taken_timestamp_takes_the_next_microstep() {
        let ch = channel();
        ch.push_physical(3 * S, 1);
        ch.push_physical(3 * S, 2);

        ch.wake_wakers(3 * S);
        assert_eq!(latest(&ch), Some((1, 3 * S)));
        ch.wake_wakers((3 * S).next_microstep());
        assert_eq!(latest(&ch), Some((2, (3 * S).next_microstep())));
    }

    #[test]
    fn a_value_that_is_not_late_is_handled_at_the_timestamp_it_was_sent_for() {
        let ch = channel();
        ch.wake_wakers(5 * S); // The node is at 5s.
        ch.push(6 * S, 60, false);
        assert_eq!(ch.next_event_timestamp(), Some(6 * S));

        ch.wake_wakers(6 * S);
        assert_eq!(latest(&ch), Some((60, 6 * S)));
        assert_eq!(ch.get(6 * S).as_deref(), Some(&60));
    }

    #[test]
    fn a_late_value_is_handled_one_microstep_after_the_current_timestamp() {
        let ch = late_channel();
        let current_timestamp = (5 * S).next_microstep();
        ch.wake_wakers(current_timestamp);
        ch.push(3 * S, 30, false);
        assert_eq!(
            ch.next_event_timestamp(),
            Some(current_timestamp.next_microstep())
        );
    }

    #[test]
    #[should_panic(expected = "the node handled 5s before a value for 3s")]
    fn a_late_value_of_a_sender_without_a_maxwait_is_a_scheduling_bug() {
        let ch = channel();
        ch.wake_wakers(5 * S);
        ch.push(3 * S, 30, false);
    }

    #[test]
    fn a_value_sent_for_the_current_timestamp_is_late() {
        let ch = late_channel();
        ch.wake_wakers(5 * S);
        ch.push(5 * S, 50, false);
        assert_eq!(ch.next_event_timestamp(), Some((5 * S).next_microstep()));
    }

    #[test]
    fn a_late_value_keeps_the_timestamp_that_it_was_sent_for() {
        let ch = late_channel();
        ch.wake_wakers(5 * S);
        ch.push(3 * S, 30, false);

        let handled_at = (5 * S).next_microstep();
        ch.wake_wakers(handled_at);
        assert_eq!(latest(&ch), Some((30, 3 * S)));
        // The value is present at the timestamp at which the node handles it.
        assert_eq!(ch.get(handled_at).as_deref(), Some(&30));
        assert!(ch.get(3 * S).is_none());
    }

    /// Deliver the queued values of a channel one timestamp at a time; return each value with
    /// the timestamp at which the node handles it.
    fn handled(ch: &InputChannel<i64>) -> Vec<(i64, Time)> {
        let mut handled = Vec::new();
        while let Some(handling_timestamp) = ch.next_event_timestamp() {
            ch.wake_wakers(handling_timestamp);
            handled.push((*ch.get(handling_timestamp).unwrap(), handling_timestamp));
        }
        handled
    }

    /// The timestamp `microsteps` after 5s.
    fn after_5s(microsteps: usize) -> Time {
        (0..microsteps).fold(5 * S, |timestamp, _| timestamp.next_microstep())
    }

    #[test]
    fn late_values_are_handled_in_the_order_sent_one_microstep_apart() {
        let ch = late_channel();
        ch.wake_wakers(5 * S);
        ch.push(1 * S, 10, false);
        ch.push(2 * S, 20, false);
        ch.push(3 * S, 30, false);
        assert_eq!(
            handled(&ch),
            [(10, after_5s(1)), (20, after_5s(2)), (30, after_5s(3))]
        );
    }

    #[test]
    fn a_late_value_follows_the_late_values_that_still_wait() {
        let ch = late_channel();
        ch.wake_wakers(5 * S);
        ch.push(1 * S, 10, false);
        ch.push(2 * S, 20, false);
        ch.wake_wakers(after_5s(1)); // The node handles the first late value.
        ch.push(3 * S, 30, false);
        assert_eq!(handled(&ch), [(20, after_5s(2)), (30, after_5s(3))]);
    }

    #[test]
    fn a_late_value_at_the_timestamp_of_a_value_that_is_not_late_moves_one_microstep_on() {
        let ch = late_channel();
        ch.wake_wakers(5 * S);
        ch.push(1 * S, 10, false);
        ch.push(2 * S, 20, false);
        ch.push(3 * S, 30, false);
        // This value is not late, and its timestamp is the one that the second late value has.
        ch.push(after_5s(2), 52, false);
        assert_eq!(
            handled(&ch),
            [
                (10, after_5s(1)),
                (52, after_5s(2)),
                (20, after_5s(3)),
                (30, after_5s(4))
            ]
        );
    }

    #[test]
    fn a_physical_value_waits_in_the_channel_without_lowering_ent() {
        let ch = channel();
        ch.wake_wakers(5 * S);
        ch.update_remote_ent(10 * S);
        // The sender did not promise this value, which it sent at a physical timestamp.
        ch.push(3 * S, 30, true);
        assert_eq!(ch.next_event_timestamp(), Some(after_5s(1)));
        assert_eq!(ch.ent(), 10 * S);

        ch.push(7 * S, 70, true); // A physical value that is not late.
        assert_eq!(ch.ent(), 10 * S);
        assert!(ch.wake_wakers(after_5s(1))); // The timestamp of a physical value is physical.
    }

    #[test]
    fn ent_promises_only_logical_events() {
        let ch = channel();
        ch.push(3 * S, 30, true); // This frame carries a physical value.
        ch.update_remote_ent(5 * S);
        ch.push(7 * S, 70, false); // The next frame carries a logical value.
        ch.update_remote_ent(10 * S);

        // The physical value is delivered before the logical value.
        assert_eq!(ch.next_event_timestamp(), Some(3 * S));
        assert_eq!(ch.ent(), 7 * S); // Only the queued logical value lowers ENT.
    }

    #[test]
    fn an_input_with_a_maxwait_promises_nothing_earlier_than_the_timestamp_after_the_current_one() {
        let ch = channel();
        ch.maxwait.set(Some(Time::ZERO));
        ch.update_remote_ent(2 * S);
        assert_eq!(ch.ent(), 2 * S);

        ch.wake_wakers(5 * S); // The node went on to 5s without the sender.
        // The sender may still send for 2s, and the node handles that value at (5s, 1).
        assert_eq!(ch.ent(), after_5s(1));

        ch.push(2 * S, 20, false);
        assert_eq!(ch.ent(), after_5s(1)); // A late value is a logical event.
        ch.wake_wakers(after_5s(1));
        assert_eq!(ch.ent(), after_5s(2));

        ch.update_remote_ent(8 * S); // The sender has caught up.
        assert_eq!(ch.ent(), 8 * S);
    }

    #[test]
    #[should_panic(expected = "lowered its ENT promise")]
    fn a_promise_never_moves_backwards() {
        let ch = channel();
        ch.update_remote_ent(5 * S);
        ch.update_remote_ent(4 * S);
    }

    #[test]
    fn a_closing_from_the_wall_clock_is_no_promise_and_a_supplied_closing_is_one() {
        let ch = channel();
        ch.close_at(1 * S, true);
        assert_eq!(ch.ent(), Time::FOREVER);

        let supplied = channel();
        supplied.close_at(1 * S, false);
        assert_eq!(supplied.ent(), 1 * S);
    }

    #[test]
    #[should_panic(expected = "does not follow the values that it holds")]
    fn a_channel_does_not_close_before_a_value_that_it_holds() {
        let ch = channel();
        ch.push(2 * S, 1, false);
        ch.close_at(1 * S, false);
    }

    #[test]
    fn a_port_uses_bincode_over_tcp_until_set_otherwise() {
        let scheduler = Rc::new(NodeScheduler::new(Rc::new(Runtime::new())));
        let mut builder = Builder::new(0, scheduler);
        let _first: InputPort<i64> = builder.input();
        let out: OutputPort<i64> = builder.output();
        let described = out.channel.setting.describe();
        // A port is known by its position among the ports its node built.
        assert_eq!(described.id, 1);
        assert_eq!(described.serializers, ["bincode"]);
        assert_eq!(described.transports, ["tcp"]);

        out.add_serializer(Decimal);
        // An output keeps a serializer for each choice that its connections make.
        let serializers = out.channel.setting.describe().serializers;
        assert_eq!(serializers, ["bincode", Decimal.name()]);

        out.set_serializer(Decimal);
        out.set_transport(Loopback);
        let described = out.channel.setting.describe();
        assert_eq!(described.serializers, [Decimal.name()]);
        assert_eq!(described.transports, [Transport::name(&Loopback)]);
    }

    #[test]
    fn output_channel_fans_out_to_every_sender() {
        let ch = OutputChannel::<i64>::new(PortSetting::new(crate::coordinator::PortId {
            node_id: 1,
            port_id: 0,
        }));
        let log = Rc::new(RefCell::new(Vec::new()));
        for connection in [1, 2] {
            let log = log.clone();
            ch.senders
                .borrow_mut()
                .push(Box::new(move |timestamp, ent, physical, value| {
                    log.borrow_mut()
                        .push((connection, timestamp, ent, physical, value.copied()));
                }));
        }

        *ch.cell.borrow_mut() = Some(7);
        ch.send(1 * S, 2 * S, true);
        // Both connections carry the timestamp's value.
        assert_eq!(
            *log.borrow(),
            vec![
                (1, 1 * S, 2 * S, true, Some(7)),
                (2, 1 * S, 2 * S, true, Some(7))
            ]
        );

        ch.send(2 * S, 3 * S, false);
        // A timestamp without a value still sends its frame on every connection.
        assert_eq!(
            log.borrow()[2..],
            [
                (1, 2 * S, 3 * S, false, None),
                (2, 2 * S, 3 * S, false, None)
            ]
        );

        ch.close();
        ch.send(3 * S, 4 * S, false);
        assert_eq!(log.borrow().len(), 4); // Closing the channel removes all sender callbacks.
    }

    // These integration tests drive port futures through the scheduler.

    use crate::runtime::Runtime;
    use std::cell::Cell;

    struct Rig {
        scheduler: Rc<NodeScheduler>,
    }

    impl Rig {
        fn new() -> Self {
            let scheduler = NodeScheduler::fast_forward();
            Self { scheduler }
        }

        fn port(&self) -> (InputPort<i64>, Rc<InputChannel<i64>>) {
            InputPort::local(&self.scheduler)
        }

        /// Run tasks and advance timestamps until no immediate work remains.
        fn settle(&self) {
            self.scheduler.run_until_idle();
        }
    }

    #[test]
    fn a_value_that_arrives_after_its_receiver_was_interrupted_is_not_handled() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        channel.update_remote_ent(1 * NS);
        rig.scheduler.shut_down_now();
        rig.settle();
        assert!(rig.scheduler.now() > 1 * NS); // The node shut down at a wall-clock timestamp.

        // The sender was not interrupted yet. Its value is for a timestamp that the node did
        // not handle, so the value is not late, though the node shut down after that timestamp.
        channel.push(1 * NS, 7, false);
        rig.settle();
        assert!(port.latest().is_none());
    }

    #[test]
    fn wait_delivers_after_arrival_and_ends_on_close() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let seen = Rc::new(RefCell::new(Vec::new()));
        let done = Rc::new(Cell::new(false));

        let (out, fin) = (seen.clone(), done.clone());
        rig.scheduler.spawn_user_task(async move {
            while let Some((value, timestamp)) = port.wait().await {
                out.borrow_mut().push((*value, timestamp));
            }
            fin.set(true);
        });
        rig.settle(); // The task waits because the input is empty and still open.
        assert!(seen.borrow().is_empty());

        // Receiving a value and its ENT allows the idle scheduler to advance.
        channel.push(1 * S, 42, false);
        channel.update_remote_ent(2 * S);
        rig.settle();
        assert_eq!(*seen.borrow(), vec![(42, 1 * S)]);
        assert_eq!(rig.scheduler.now(), 1 * S);

        channel.close(0, &rig.scheduler);
        rig.settle();
        // The waiter finishes after consuming all values from the closed input.
        assert!(done.get());
    }

    #[test]
    fn tasks_that_wait_for_one_input_resume_in_the_order_they_were_spawned() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let port = Rc::new(port);
        let order = Rc::new(RefCell::new(Vec::new()));

        for task in 0..16 {
            let (port, order) = (port.clone(), order.clone());
            rig.scheduler.spawn_user_task(async move {
                port.wait().await;
                order.borrow_mut().push(task);
            });
        }
        rig.settle();

        channel.push(1 * S, 42, false);
        channel.update_remote_ent(2 * S);
        rig.settle();
        assert_eq!(*order.borrow(), (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn a_pending_promise_blocks_until_resolved() {
        let rig = Rig::new();
        let (left, left_ch) = rig.port();
        let (_right, right_ch) = rig.port();
        let seen = Rc::new(RefCell::new(Vec::new()));

        let out = seen.clone();
        rig.scheduler.spawn_user_task(async move {
            if let Some((value, _)) = left.wait().await {
                out.borrow_mut().push(*value);
            }
        });
        rig.settle();

        // The right input may still deliver a value at the left input's queued timestamp.
        left_ch.push(2 * S, 1, false);
        left_ch.update_remote_ent(4 * S);
        right_ch.update_remote_ent(2 * S);
        rig.scheduler.try_advance();
        rig.settle();
        // An ENT equal to the pending timestamp still blocks delivery.
        assert!(seen.borrow().is_empty());
        assert_eq!(rig.scheduler.now(), Time::ZERO);

        // Advancing the right input's ENT past 2s allows delivery.
        right_ch.update_remote_ent(4 * S);
        rig.scheduler.try_advance();
        rig.settle();
        assert_eq!(*seen.borrow(), vec![1]);
        assert_eq!(rig.scheduler.now(), 2 * S);
    }

    #[test]
    fn simultaneous_timestamps_settle_in_one_instant() {
        let rig = Rig::new();
        let (left, left_ch) = rig.port();
        let (right, right_ch) = rig.port();
        let seen = Rc::new(RefCell::new(Vec::new()));

        let out = seen.clone();
        rig.scheduler.spawn_user_task(async move {
            if let Some((value, _)) = left.wait().await {
                // Both input values must be visible before either waiting task runs.
                let sibling = right.latest().map(|(v, timestamp)| (*v, timestamp));
                out.borrow_mut().push((*value, sibling));
            }
        });
        rig.settle();

        left_ch.push(2 * S, 1, false);
        left_ch.update_remote_ent(4 * S);
        right_ch.push(2 * S, 7, false);
        right_ch.update_remote_ent(4 * S);
        rig.scheduler.try_advance();
        rig.settle();

        // A single clock advance delivers both values at 2s.
        assert_eq!(*seen.borrow(), vec![(1, Some((7, 2 * S)))]);
        assert_eq!(rig.scheduler.now(), 2 * S);
    }

    #[test]
    fn wait_resolves_via_latest_even_after_further_advances() {
        let rig = Rig::new();
        let (right, right_ch) = rig.port();
        let (_left, left_ch) = rig.port();
        let seen = Rc::new(RefCell::new(Vec::new()));

        let out = seen.clone();
        rig.scheduler.spawn_user_task(async move {
            if let Some((value, timestamp)) = right.wait().await {
                out.borrow_mut().push((*value, timestamp));
            }
        });
        rig.settle();

        right_ch.push(3 * S, 30, false);
        right_ch.update_remote_ent(10 * S);
        left_ch.push(5 * S, 50, false);
        left_ch.update_remote_ent(10 * S);
        rig.scheduler.try_advance();
        rig.scheduler.try_advance();
        assert_eq!(rig.scheduler.now(), 5 * S);
        rig.settle();

        assert_eq!(*seen.borrow(), vec![(30, 3 * S)]);
    }

    #[test]
    fn wait_baseline_is_at_call_not_first_poll() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let scheduler = rig.scheduler.clone();
        let seen = Rc::new(RefCell::new(None));

        let out = seen.clone();
        rig.scheduler.spawn_user_task(async move {
            let pending = port.wait();
            // A value may arrive after wait() is called but before its first poll.
            channel.push(1 * S, 7, false);
            channel.close(0, &scheduler);
            scheduler.try_advance();
            *out.borrow_mut() = Some(pending.await.map(|(value, timestamp)| (*value, timestamp)));
        });
        rig.settle();

        assert_eq!(*seen.borrow(), Some(Some((7, 1 * S))));
    }

    #[test]
    fn wait_drains_a_closed_queue_before_ending() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let seen = Rc::new(RefCell::new(Vec::new()));
        let done = Rc::new(Cell::new(false));

        let (out, fin) = (seen.clone(), done.clone());
        rig.scheduler.spawn_user_task(async move {
            while let Some((value, _)) = port.wait().await {
                out.borrow_mut().push(*value);
            }
            fin.set(true);
        });
        rig.settle();

        channel.push(1 * S, 1, false);
        channel.push(2 * S, 2, false);
        channel.close(0, &rig.scheduler); // Closing the input preserves its queued values.
        rig.settle();

        // The scheduler delivers both queued timestamps before the waiter observes closure.
        assert_eq!(*seen.borrow(), vec![1, 2]);
        assert!(done.get());
        // The closing has a timestamp of its own, after the last value.
        assert_eq!(rig.scheduler.now(), (2 * S).next_microstep());
    }

    #[test]
    fn an_input_is_closed_from_the_timestamp_of_its_closing() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let port = Rc::new(port);
        let seen = Rc::new(RefCell::new(Vec::new()));
        let (reader, out, scheduler) = (port.clone(), seen.clone(), rig.scheduler.clone());
        rig.scheduler.spawn_user_task(async move {
            while !reader.closed() {
                let value = reader.wait().await.map(|(value, _)| *value);
                out.borrow_mut()
                    .push((value, scheduler.now(), reader.closed()));
            }
        });
        channel.push(1 * S, 1, false);
        channel.close(0, &rig.scheduler);
        assert!(!port.closed()); // The node has not handled the closing.
        rig.settle();
        // The input is open at the timestamp of its last value, and closes one microstep later.
        let closing_timestamp = (1 * S).next_microstep();
        assert_eq!(
            *seen.borrow(),
            [(Some(1), 1 * S, false), (None, closing_timestamp, true)]
        );
    }

    #[test]
    fn a_close_resumes_the_waiter_at_a_physical_timestamp() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let seen = Rc::new(Cell::new(None));

        let (out, scheduler) = (seen.clone(), rig.scheduler.clone());
        rig.scheduler.spawn_user_task(async move {
            assert!(port.wait().await.is_none());
            out.set(Some((scheduler.now(), scheduler.is_physical.get())));
        });
        rig.settle(); // The waiter is suspended at the initial timestamp.

        // The closing gets a timestamp from the wall clock.
        channel.close(0, &rig.scheduler);
        rig.settle();
        let (timestamp, physical) = seen.get().unwrap();
        assert!(timestamp > Time::ZERO, "{timestamp}");
        assert!(physical);
    }

    #[test]
    fn a_close_resumes_every_waiter_at_one_timestamp() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let port = Rc::new(port);
        let seen = Rc::new(RefCell::new(Vec::new()));
        for _ in 0..2 {
            let (port, out, scheduler) = (port.clone(), seen.clone(), rig.scheduler.clone());
            rig.scheduler.spawn_user_task(async move {
                assert!(port.wait().await.is_none());
                out.borrow_mut().push(scheduler.now());
            });
        }
        rig.settle();

        channel.close(0, &rig.scheduler);
        rig.settle();
        let seen = seen.borrow();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0], seen[1]);
    }

    #[test]
    fn a_forever_promise_is_not_a_close() {
        let rig = Rig::new();
        let (port, channel) = rig.port();
        let done = Rc::new(Cell::new(false));

        // An ENT of FOREVER rules out logical values but does not close the input.
        channel.update_remote_ent(Time::FOREVER);
        let fin = done.clone();
        rig.scheduler.spawn_user_task(async move {
            assert!(port.wait().await.is_none());
            fin.set(true);
        });
        rig.settle();
        assert!(!done.get()); // The open input can still receive physical values.

        channel.close(0, &rig.scheduler);
        rig.settle();
        assert!(done.get());
    }

    #[test]
    fn a_physical_value_marks_its_timestamp_and_only_its_timestamp() {
        let rig = Rig::new();
        let (_port, channel) = rig.port();

        channel.push_physical(3 * S, 7);
        channel.update_remote_ent(4 * S);
        rig.scheduler.try_advance();
        assert_eq!(rig.scheduler.now(), 3 * S);
        assert!(rig.scheduler.is_physical.get());

        channel.push(5 * S, 1, false);
        channel.update_remote_ent(6 * S);
        rig.scheduler.try_advance();
        assert_eq!(rig.scheduler.now(), 5 * S);
        // A later logical event clears the timestamp's physical flag.
        assert!(!rig.scheduler.is_physical.get());
    }
}
