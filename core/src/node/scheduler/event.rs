use crate::time::Time;

/// Supplies events and ENT promises so the scheduler can order timestamps safely.
pub trait EventSource {
    /// Earliest Next Timestamp (ENT): no logical event may arrive at a smaller timestamp.
    fn ent(&self) -> Time;

    /// The timestamp of the earliest event that the source holds.
    fn next_event_timestamp(&self) -> Option<Time>;

    /// The earliest timestamp at which the node can handle an event that the source's sender has
    /// yet to send. `FOREVER` for a source that has no sender.
    fn earliest_arrival(&self) -> Time {
        Time::FOREVER
    }

    /// How long the node waits for the source's sender, once the wall clock has reached
    /// `timestamp`, before it handles `timestamp` without the sender; `None` is without limit.
    fn maxwait_at(&self, _timestamp: Time) -> Option<Time> {
        None
    }

    /// Deliver events through `time`, wake their tasks, and report whether any event was physical.
    fn wake_wakers(&self, time: Time) -> bool;
}

/// Receives completed timestamp frames and closes when the node finishes producing output.
pub trait EventSink {
    fn send(&self, timestamp: Time, ent: Time, physical: bool);
    fn close(&self);
}
