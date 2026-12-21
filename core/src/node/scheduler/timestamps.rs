use std::time::Instant;

use super::NodeScheduler;
use super::shutdown::Stage;
use crate::node::ExecutionMode;
use crate::time::Time;

impl NodeScheduler {
    /// Advance logical time and deliver all events through the new timestamp.
    pub fn advance_to(&self, time: Time) {
        assert!(
            time > self.now.get(),
            "cannot advance to {time} from {}",
            self.now.get()
        );
        self.now.set(time);
        self.timestamp_complete.set(false);
        self.is_physical.set(false);
        self.notify_advance();
        self.deliver_events();
    }

    /// Tell the plugins that the node has moved to its current timestamp. A node without a
    /// plugin reads no clock for it.
    pub(super) fn notify_advance(&self) {
        if self.plugins.borrow().is_empty() {
            return;
        }
        let (timestamp, wall_clock) = (self.now(), self.physical_now());
        self.call_plugins(|plugin| plugin.on_advance(timestamp, wall_clock));
    }

    /// Deliver the events that the sources hold for the current timestamp. An event that a
    /// source receives for this timestamp from now on is late.
    pub(super) fn deliver_events(&self) {
        for source in self.event_sources.borrow().iter() {
            if source.wake_wakers(self.now()) {
                self.is_physical.set(true);
            }
        }
    }

    /// Send the current timestamp's output and ENT promise exactly once.
    pub(super) fn send_frame(&self, ent: impl FnOnce() -> Time) {
        if self.timestamp_complete.get() {
            return;
        }
        let (timestamp, ent) = (self.now(), ent());
        assert!(
            ent > timestamp,
            "ENT would be less than timestamp: {ent} < {timestamp}"
        );
        for sink in self.event_sinks.borrow().iter() {
            sink.send(timestamp, ent, self.is_physical.get());
        }
        self.timestamp_complete.set(true);
    }

    /// Return the minimum ENT across all sources, excluding physical events.
    pub fn ent(&self) -> Time {
        self.event_sources
            .borrow()
            .iter()
            .map(|source| source.ent())
            .min()
            .unwrap_or(Time::FOREVER)
    }

    /// Return the timestamp of the earliest event that the node has still to handle: a value,
    /// a result, a closing, a timer or a task that a future of another runtime woke.
    pub(super) fn next_event_timestamp(&self) -> Option<Time> {
        let sources = self.event_sources.borrow();
        let timestamps = sources
            .iter()
            .filter_map(|source| source.next_event_timestamp());
        timestamps.min()
    }

    /// Return the node's earliest event, once each sender has either promised a later timestamp
    /// or has a maxwait. `None` if the node has no event or waits for a sender without limit.
    pub(super) fn next_timestamp(&self) -> Option<TimestampLimit> {
        let queued = self.next_event_timestamp();
        let timestamp = self.shutdown.get().next_timestamp(queued)?;
        if timestamp <= self.now() {
            return None;
        }
        self.wait_limit(timestamp)
    }

    /// Return the limit of the node's wait at `timestamp` for the senders whose next event the
    /// node may have to handle there or earlier. `None` if the node waits for one of them
    /// without limit.
    pub(super) fn wait_limit(&self, timestamp: Time) -> Option<TimestampLimit> {
        let mut maxwait = None;
        // Equality must wait: a sender that promised 2s may still send for 2s.
        for source in self
            .event_sources
            .borrow()
            .iter()
            .filter(|source| source.earliest_arrival() <= timestamp)
        {
            let source_maxwait = match self.execution_mode.get() {
                ExecutionMode::Realtime => source.maxwait_at(timestamp)?,
                // A maxwait is wall-clock time, which FastForward mode does not wait for.
                ExecutionMode::FastForward => return None,
            };
            maxwait = maxwait.max(Some(source_maxwait));
        }
        Some(TimestampLimit { timestamp, maxwait })
    }

    /// Return when the node's wait at a timestamp is over, or `None` in FastForward mode, which
    /// does not wait for the wall clock.
    pub(super) fn due(&self, wait_limit: &TimestampLimit) -> Option<Instant> {
        match self.execution_mode.get() {
            ExecutionMode::Realtime => {
                let maxwait = wait_limit.maxwait.unwrap_or(Time::ZERO);
                Some(self.start_time.get() + wait_limit.timestamp.duration() + maxwait.duration())
            }
            ExecutionMode::FastForward => None,
        }
    }

    /// Advance if the next timestamp is due; return whether time advanced.
    pub(super) fn advance_if_due(&self, next: Option<TimestampLimit>) -> bool {
        match next {
            Some(next) if self.due(&next).is_none_or(|due| due <= Instant::now()) => {
                if self.shutdown.get() == Stage::At(next.timestamp) {
                    self.finish_at(next.timestamp, false);
                } else {
                    self.advance_to(next.timestamp);
                }
                true
            }
            _ => false,
        }
    }
}

/// A timestamp, and how long the node waits for its senders there.
pub(super) struct TimestampLimit {
    pub(super) timestamp: Time,
    /// The longest maxwait among the senders that may still send for the timestamp. The node
    /// waits this long after the wall clock has reached the timestamp, and then goes on without
    /// them. `None` if no sender may still send for it.
    pub(super) maxwait: Option<Time>,
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    use futures::channel::oneshot;

    use super::super::testing::{FixedSource, Frames, RecordingSink};
    use super::*;
    use crate::app::{Builder, ExternalTask, InputPort};
    use crate::node::alarms::Alarms;
    use crate::node::{EventSink, Node};
    use crate::plugin::Plugin;
    use crate::time::{HOUR, MS, S};

    /// Keeps each timestamp that its node moves to, with the wall clock that came with it.
    struct AdvanceLog(Rc<RefCell<Vec<(Time, Time)>>>);

    impl Plugin for AdvanceLog {
        fn on_advance(&mut self, timestamp: Time, wall_clock: Time) {
            self.0.borrow_mut().push((timestamp, wall_clock));
        }
    }

    #[test]
    fn a_plugin_gets_each_timestamp_that_the_node_moves_to_with_the_wall_clock_of_the_node() {
        let scheduler = NodeScheduler::realtime(5 * S);
        let advances = Rc::new(RefCell::new(Vec::new()));
        let advance_log = Box::new(AdvanceLog(advances.clone()));
        scheduler.plugins.borrow_mut().push(advance_log);

        scheduler.advance_to(1 * S);
        scheduler.set_physical_now(7 * S);
        scheduler.shut_down_at(2 * S);
        // The shutdown timestamp is the last that the node moves to.
        assert!(scheduler.try_advance());
        assert!(!scheduler.try_advance());

        let advances = advances.borrow();
        let timestamps: Vec<Time> = advances.iter().map(|(timestamp, _)| *timestamp).collect();
        assert_eq!(timestamps, [1 * S, 2 * S]);
        // The wall clock is read at the moment of the move.
        for ((_, wall_clock), physical_now) in advances.iter().zip([5 * S, 7 * S]) {
            let read_after = *wall_clock - physical_now;
            assert!(
                Time::ZERO <= read_after && read_after < 1 * S,
                "{wall_clock}"
            );
        }
    }

    #[test]
    fn ent_is_the_min_over_all_event_sources() {
        let scheduler = NodeScheduler::fast_forward();
        assert_eq!(scheduler.ent(), Time::FOREVER);
        scheduler.add_source(FixedSource::new(5 * S, true));
        // An empty source's ENT still constrains the node.
        scheduler.add_source(FixedSource::new(2 * S, false));
        assert_eq!(scheduler.ent(), 2 * S);
    }

    #[test]
    fn try_advance_delivers_the_earliest_consumable() {
        let scheduler = NodeScheduler::fast_forward();
        // One source already has a value at 1s.
        scheduler.add_source(FixedSource::new(1 * S, true));
        // Another source rules out values before 2s.
        scheduler.add_source(FixedSource::new(2 * S, false));

        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), 1 * S); // The 1s event is earlier than every unresolved ENT.
    }

    #[test]
    fn try_advance_blocks_on_an_equal_possibility() {
        let scheduler = NodeScheduler::fast_forward();
        // The left source already has its 2s event.
        scheduler.add_source(FixedSource::new(2 * S, true));
        let announced = FixedSource::new(2 * S, false); // The right source may still deliver at 2s.
        scheduler.add_source(announced.clone());

        assert!(!scheduler.try_advance());
        // The right source has not resolved its 2s event yet.
        assert_eq!(scheduler.now(), Time::ZERO);

        announced.ready.set(Some(2 * S)); // The right source's simultaneous event has arrived.
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), 2 * S); // Both sources can now deliver at the same timestamp.
    }

    #[test]
    fn closed_upstream_does_not_veto() {
        let scheduler = NodeScheduler::fast_forward();
        // This source has closed and has no queued values.
        scheduler.add_source(FixedSource::new(Time::FOREVER, false));
        scheduler.add_source(FixedSource::new(3 * S, true)); // Another source has a value at 3s.

        scheduler.try_advance();
        assert_eq!(scheduler.now(), 3 * S); // The closed source cannot block the 3s event.
    }

    #[test]
    fn a_timestamp_is_completed_once() {
        let scheduler = NodeScheduler::fast_forward();
        let sink = RecordingSink::new();
        scheduler.add_sink(sink.clone());
        let source = FixedSource::new(1 * S, true);
        scheduler.add_source(source.clone());

        scheduler.try_advance();
        assert!(sink.sent.borrow().is_empty()); // A timestamp's frame is sent after its tasks run.
        assert_eq!(scheduler.now(), 1 * S);

        source.ent.set(Time::FOREVER); // The source has no remaining logical events.
        source.ready.set(None);
        scheduler.try_advance();
        assert_eq!(*sink.sent.borrow(), vec![(1 * S, Time::FOREVER, false)]);

        scheduler.try_advance();
        // A completed timestamp never sends a second frame.
        assert_eq!(sink.sent.borrow().len(), 1);
    }

    #[test]
    fn an_elapsed_wait_is_delivered_before_later_inputs() {
        let scheduler = NodeScheduler::fast_forward();
        let alarms = Rc::new(Alarms::new());
        let alarm = alarms.set(700 * MS, false);
        scheduler.add_source(alarms.clone());
        scheduler.add_source(FixedSource::new(1 * S, true));
        scheduler.add_source(FixedSource::new(2 * S, false));

        scheduler.try_advance();
        assert_eq!(scheduler.now(), 700 * MS);
        assert!(!scheduler.is_physical.get()); // This alarm was created at a logical timestamp.

        drop(alarm); // Completing the wait removes its alarm.
        scheduler.try_advance();
        assert_eq!(scheduler.now(), 1 * S);
    }

    #[test]
    #[should_panic(expected = "ENT would be less than timestamp")]
    fn an_unconsumed_event_at_the_idle_point_is_a_scheduling_bug() {
        let scheduler = NodeScheduler::fast_forward();
        let alarms = Rc::new(Alarms::new());
        let _unconsumed = alarms.set(700 * MS, false);
        scheduler.add_source(alarms.clone());

        scheduler.try_advance();
        assert_eq!(scheduler.now(), 700 * MS);
        // An unconsumed alarm would make ENT equal the completed timestamp, violating ENT > now.
        scheduler.try_advance();
    }

    #[test]
    fn concurrent_waits_deliver_in_timestamp_order() {
        let scheduler = NodeScheduler::fast_forward();
        let alarms = Rc::new(Alarms::new());
        let first = alarms.set(700 * MS, false);
        let second = alarms.set(1 * S, false);
        scheduler.add_source(alarms.clone());
        scheduler.add_source(FixedSource::new(2 * S, false));

        scheduler.try_advance();
        assert_eq!(scheduler.now(), 700 * MS);

        drop(first);
        scheduler.try_advance();
        assert_eq!(scheduler.now(), 1 * S);

        drop(second);
        scheduler.try_advance();
        assert_eq!(scheduler.now(), 1 * S); // No remaining source has an event to deliver.
    }

    #[test]
    fn try_advance_without_a_ready_head_is_a_no_op() {
        let scheduler = NodeScheduler::fast_forward();
        assert!(!scheduler.try_advance());
        assert_eq!(scheduler.now(), Time::ZERO); // No source has a pending event.

        // This source has an ENT promise but no event.
        scheduler.add_source(FixedSource::new(5 * S, false));
        assert!(!scheduler.try_advance());
        assert_eq!(scheduler.now(), Time::ZERO);
    }

    #[test]
    fn a_physical_source_is_delivered_but_never_promised() {
        let scheduler = NodeScheduler::fast_forward();
        let sink = RecordingSink::new();
        scheduler.add_sink(sink.clone());
        let action = FixedSource::physical(3 * S);
        scheduler.add_source(action.clone());
        // An empty input promises no logical values before 5s.
        scheduler.add_source(FixedSource::new(5 * S, false));
        assert_eq!(scheduler.ent(), 5 * S); // Physical events do not lower the node's ENT.

        scheduler.try_advance();
        assert_eq!(scheduler.now(), 3 * S); // Physical events still advance logical time.

        action.ready.set(None); // The physical event has been consumed.
        scheduler.try_advance();
        // The output frame records the timestamp's physical origin.
        assert_eq!(*sink.sent.borrow(), vec![(3 * S, 5 * S, true)]);
    }

    #[test]
    #[should_panic(expected = "already completed")]
    fn setting_an_output_at_the_start_timestamp_is_a_bug() {
        let scheduler = NodeScheduler::fast_forward();
        let mut builder = Builder::new(0, scheduler);
        let out = builder.output::<i64>();
        out.set(1); // The initial timestamp is already complete, so setting output must fail.
    }

    #[test]
    fn a_pending_physical_wait_is_delivered_at_its_own_timestamp() {
        let scheduler = NodeScheduler::fast_forward();
        let _alarm = scheduler.alarms.set(2 * S, true);
        scheduler.add_source(FixedSource::new(5 * S, true));
        assert_eq!(scheduler.ent(), 5 * S); // Physical alarms are excluded from ENT.

        scheduler.try_advance();
        // The physical alarm executes before the later logical event.
        assert_eq!(scheduler.now(), 2 * S);
    }

    #[test]
    fn the_default_mode_lets_physical_time_reach_the_timestamp() {
        let scheduler = NodeScheduler::realtime(Time::ZERO);
        let _alarm = scheduler.alarms.set(HOUR, false);

        assert!(!scheduler.try_advance());
        // The timestamp is not yet due on the wall clock.
        assert_eq!(scheduler.now(), Time::ZERO);

        scheduler.set_physical_now(HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    /// Create a node that waits for the wall clock and has an event at 1h, and a sender of the
    /// node that has promised nothing and whose connection has this maxwait.
    fn node_and_sender(maxwait: Option<Time>) -> (Rc<NodeScheduler>, Rc<FixedSource>) {
        let scheduler = NodeScheduler::realtime(Time::ZERO);
        scheduler.add_source(FixedSource::new(HOUR, true));
        let sender = FixedSource::new(Time::ZERO, false);
        sender.maxwait.set(maxwait);
        scheduler.add_source(sender.clone());
        (scheduler, sender)
    }

    #[test]
    fn without_a_maxwait_a_node_waits_for_its_sender_without_limit() {
        let (scheduler, sender) = node_and_sender(None);
        scheduler.set_physical_now(1000 * HOUR);
        assert!(!scheduler.try_advance());
        assert_eq!(scheduler.now(), Time::ZERO);

        sender.ent.set(2 * HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    #[test]
    fn a_node_goes_on_without_its_sender_once_its_timestamp_plus_the_maxwait_has_passed() {
        let (scheduler, _sender) = node_and_sender(Some(2 * HOUR));
        scheduler.set_physical_now(2 * HOUR); // Half of the maxwait is over.
        assert!(!scheduler.try_advance());
        assert_eq!(scheduler.now(), Time::ZERO);

        scheduler.set_physical_now(3 * HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    #[test]
    fn a_node_does_not_wait_for_the_maxwait_of_a_sender_that_has_promised_a_later_timestamp() {
        let (scheduler, sender) = node_and_sender(Some(2 * HOUR));
        scheduler.set_physical_now(HOUR);
        sender.ent.set(HOUR); // The sender may still send for 1h.
        assert!(!scheduler.try_advance());

        sender.ent.set(HOUR.next_microstep());
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    #[test]
    fn with_a_maxwait_of_zero_a_node_does_not_wait_for_its_sender() {
        let (scheduler, _sender) = node_and_sender(Some(Time::ZERO));
        scheduler.set_physical_now(HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    /// Add a second sender that has promised nothing, with a maxwait of 3h.
    fn add_slower_sender(scheduler: &NodeScheduler) -> Rc<FixedSource> {
        let slower_sender = FixedSource::new(Time::ZERO, false);
        slower_sender.maxwait.set(Some(3 * HOUR));
        scheduler.add_source(slower_sender.clone());
        slower_sender
    }

    #[test]
    fn a_node_goes_on_once_the_maxwait_of_each_of_its_connections_is_over() {
        let (scheduler, _sender) = node_and_sender(Some(1 * HOUR));
        let _slower_sender = add_slower_sender(&scheduler);
        scheduler.set_physical_now(3 * HOUR); // The maxwait of 1h is over; that of 3h is not.
        assert!(!scheduler.try_advance());

        scheduler.set_physical_now(4 * HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    #[test]
    fn a_node_waits_for_each_sender_no_longer_than_the_maxwait_of_its_own_connection() {
        let (scheduler, _sender) = node_and_sender(Some(1 * HOUR));
        let slower_sender = add_slower_sender(&scheduler);
        scheduler.set_physical_now(2 * HOUR); // The maxwait of 1h is over.
        assert!(!scheduler.try_advance());

        // The sender with the maxwait of 3h has promised a later timestamp.
        slower_sender.ent.set(2 * HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    #[test]
    fn in_fast_forward_mode_a_maxwait_has_no_effect() {
        let (scheduler, sender) = node_and_sender(Some(Time::ZERO));
        scheduler.execution_mode.set(ExecutionMode::FastForward);
        assert!(!scheduler.try_advance()); // The node waits for its sender without limit.
        assert_eq!(scheduler.now(), Time::ZERO);

        sender.ent.set(2 * HOUR);
        assert!(scheduler.try_advance());
        assert_eq!(scheduler.now(), HOUR);
    }

    /// A node that went on to 5s without the sender of its input `late`, which has a maxwait
    /// of zero; its other input `on_time` has no maxwait, and a sender that has promised more.
    struct LateRig {
        scheduler: Rc<NodeScheduler>,
        sink: Rc<RecordingSink>,
        late: Rc<InputPort<i64>>,
        on_time: InputPort<i64>,
        /// Each value that the node's task received on `late`, the timestamp that the value was
        /// sent for, and the timestamp at which the node handled it.
        received: Rc<RefCell<Vec<(i64, Time, Time)>>>,
    }

    impl LateRig {
        /// `on_time_ent` is the promise of the sender of `on_time`.
        fn new(on_time_ent: Time) -> Self {
            let scheduler = NodeScheduler::realtime(HOUR);
            let sink = RecordingSink::new();
            scheduler.add_sink(sink.clone());
            let late = Rc::new(InputPort::local(&scheduler).0);
            late.channel.maxwait.set(Some(Time::ZERO));
            let on_time = InputPort::local(&scheduler).0;
            on_time.channel.update_remote_ent(on_time_ent);
            let received = Rc::new(RefCell::new(Vec::new()));

            let (log, clock, port) = (received.clone(), scheduler.clone(), late.clone());
            scheduler.spawn_user_task(async move {
                while let Some((value, timestamp)) = port.wait().await {
                    log.borrow_mut().push((*value, timestamp, clock.now()));
                }
            });
            let node = Node {
                scheduler: scheduler.clone(),
            };
            scheduler.spawn_user_task(async move {
                node.wait(5 * S).await;
            });
            scheduler.run_until_idle();
            assert_eq!(scheduler.now(), 5 * S);
            Self {
                scheduler,
                sink,
                late,
                on_time,
                received,
            }
        }
    }

    #[test]
    fn a_task_gets_a_late_value_one_microstep_after_the_current_timestamp() {
        let rig = LateRig::new(6 * S);
        rig.late.channel.push(3 * S, 30, false);
        rig.scheduler.run_until_idle();
        let handled_at = (5 * S).next_microstep();
        // The value keeps the timestamp that it was sent for.
        assert_eq!(*rig.received.borrow(), [(30, 3 * S, handled_at)]);
        assert_eq!(rig.scheduler.now(), handled_at);
    }

    #[test]
    fn a_node_handles_a_late_value_at_the_timestamp_that_it_promised() {
        let rig = LateRig::new(6 * S);
        // The node went on without its sender, so it promised only the timestamp after 5s.
        let handled_at = (5 * S).next_microstep();
        assert_eq!(*rig.sink.sent.borrow(), [(5 * S, handled_at, false)]);

        rig.late.channel.push(3 * S, 30, false);
        rig.scheduler.run_until_idle();
        // The timestamp of the late value is not physical, and the next promise is later.
        assert_eq!(
            rig.sink.sent.borrow()[1],
            (handled_at, handled_at.next_microstep(), false)
        );
    }

    #[test]
    fn a_wait_that_starts_at_the_timestamp_of_a_late_value_ends_at_microstep_zero() {
        let rig = LateRig::new(HOUR);
        rig.late.channel.push(3 * S, 30, false);
        rig.scheduler.run_until_idle();
        assert_eq!(rig.scheduler.now(), (5 * S).next_microstep());

        let node = Node {
            scheduler: rig.scheduler.clone(),
        };
        let woke_at = Rc::new(Cell::new(None));
        let out = woke_at.clone();
        rig.scheduler
            .spawn_user_task(async move { out.set(Some(node.wait(1 * S).await)) });
        rig.scheduler.run_until_idle();
        assert_eq!(woke_at.get(), Some(6 * S));
    }

    #[test]
    fn a_node_waits_for_its_other_senders_before_it_handles_a_late_value() {
        let handled_at = (5 * S).next_microstep();
        let rig = LateRig::new(handled_at); // The other sender may still send for (5s, 1).
        rig.late.channel.push(3 * S, 30, false);
        rig.scheduler.run_until_idle();
        assert!(rig.received.borrow().is_empty());
        assert_eq!(rig.scheduler.now(), 5 * S);

        rig.on_time.channel.update_remote_ent(7 * S);
        rig.scheduler.run_until_idle();
        assert_eq!(*rig.received.borrow(), [(30, 3 * S, handled_at)]);
    }

    #[test]
    fn a_late_value_that_arrives_after_the_node_has_shut_down_is_not_handled() {
        let rig = LateRig::new(6 * S);
        let shutdown = 5 * S + 1 * MS;
        rig.scheduler.shut_down_at(shutdown);
        rig.scheduler.run_until_idle();
        assert_eq!(rig.scheduler.now(), shutdown);
        assert!(rig.sink.closed.get());

        rig.late.channel.push(3 * S, 30, false);
        rig.scheduler.run_until_idle();
        assert!(rig.received.borrow().is_empty());
        assert_eq!(rig.scheduler.now(), shutdown);
    }

    /// Records the frames of a node, and lets a future on a worker thread end once the node has
    /// sent its first frame.
    struct ReleasingSink {
        sent: RefCell<Frames>,
        release_sender: RefCell<Option<oneshot::Sender<()>>>,
    }

    impl EventSink for ReleasingSink {
        fn send(&self, timestamp: Time, ent: Time, physical: bool) {
            self.sent.borrow_mut().push((timestamp, ent, physical));
            if let Some(release_sender) = self.release_sender.take() {
                release_sender.send(()).unwrap();
            }
        }
        fn close(&self) {}
    }

    /// Run a node that waits until 5s and then awaits what `configure` makes of an
    /// `ExternalTask`, whose result arrives after the node has completed 5s. With
    /// `is_call_physical`, 5s counts as a timestamp that came from the wall clock. Return the
    /// frames that the node sent and the timestamp at which the awaiting task continued.
    fn frames_around_a_result_after_5s(
        is_call_physical: bool,
        configure: fn(ExternalTask<()>) -> ExternalTask<()>,
    ) -> (Frames, Time) {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (release_sender, release_receiver) = oneshot::channel();
        let sink = Rc::new(ReleasingSink {
            sent: RefCell::new(Vec::new()),
            release_sender: RefCell::new(Some(release_sender)),
        });
        scheduler.add_sink(sink.clone());
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let continued_at = Rc::new(Cell::new(Time::NEVER));
        let out = continued_at.clone();
        scheduler.run_user(async move {
            node.wait(5 * S).await;
            node.scheduler.is_physical.set(is_call_physical);
            configure(node.spawn(async move { release_receiver.await.unwrap() })).await;
            out.set(node.now());
        });
        (sink.sent.take(), continued_at.get())
    }

    #[test]
    fn a_node_that_went_on_without_a_result_promises_the_timestamp_after_its_current_one() {
        let (frames, continued_at) = frames_around_a_result_after_5s(false, |external_task| {
            external_task.maxwait(Time::ZERO)
        });
        let after_5s = (5 * S).next_microstep();
        // The node handles the late result at the timestamp that it promised.
        assert_eq!(continued_at, after_5s);
        let expected = [(5 * S, after_5s, false), (after_5s, Time::FOREVER, false)];
        assert_eq!(frames, expected);
    }

    #[test]
    fn a_node_does_not_promise_a_physical_result() {
        let (frames, continued_at) = frames_around_a_result_after_5s(false, ExternalTask::physical);
        assert!(
            continued_at >= HOUR,
            "{continued_at} is not from the wall clock"
        );
        let expected = [
            (5 * S, Time::FOREVER, false),
            (continued_at, Time::FOREVER, true),
        ];
        assert_eq!(frames, expected);
    }

    #[test]
    fn a_node_does_not_promise_the_result_of_a_call_made_at_a_wall_clock_timestamp() {
        let (frames, continued_at) = frames_around_a_result_after_5s(true, |external_task| {
            external_task.maxwait(Time::ZERO)
        });
        let after_5s = (5 * S).next_microstep();
        assert_eq!(continued_at, after_5s);
        // What follows from the result follows from the wall clock too.
        let expected = [
            (5 * S, Time::FOREVER, true),
            (after_5s, Time::FOREVER, true),
        ];
        assert_eq!(frames, expected);
    }

    #[test]
    fn a_node_waits_for_a_result_until_its_timestamp_plus_its_maxwait_and_at_no_later_timestamp() {
        let scheduler = NodeScheduler::realtime(Time::ZERO);
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let (release_sender, release_receiver) = oneshot::channel::<()>();
        let external_task = node.spawn(async move { release_receiver.await.unwrap_or(()) });
        let _external_task = external_task.return_after(50 * MS).maxwait(20 * MS);
        let maxwait_at = |timestamp| scheduler.wait_limit(timestamp).unwrap().maxwait;
        // The node handles a timestamp before the one of the result without a wait.
        assert_eq!(maxwait_at(30 * MS), None);
        assert_eq!(maxwait_at(50 * MS), Some(20 * MS));
        // The wait ends when the wall clock has reached 70ms, also at a later timestamp.
        assert_eq!(maxwait_at(60 * MS), Some(10 * MS));
        assert_eq!(maxwait_at(70 * MS), Some(Time::ZERO));
        assert_eq!(maxwait_at(90 * MS), Some(Time::ZERO));
        drop(release_sender); // The future ends.
    }

    #[test]
    fn the_clock_starts_at_zero_and_jumps() {
        let scheduler = NodeScheduler::fast_forward();
        assert_eq!(scheduler.now(), Time::ZERO);
        scheduler.advance_to(Time::new(10));
        assert_eq!(scheduler.now(), Time::new(10));
    }

    #[test]
    #[should_panic(expected = "cannot advance")]
    fn the_clock_is_monotonic() {
        let scheduler = NodeScheduler::fast_forward();
        scheduler.advance_to(Time::new(10));
        scheduler.advance_to(Time::new(3));
    }

    #[test]
    #[should_panic(expected = "cannot advance")]
    fn the_clock_rejects_the_current_timestamp() {
        let scheduler = NodeScheduler::fast_forward();
        scheduler.advance_to(Time::new(10));
        scheduler.advance_to(Time::new(10)); // Advancing to the current timestamp must fail.
    }
}
