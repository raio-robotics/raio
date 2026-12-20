use crate::time::Time;

/// Supplies events and ENT promises so the scheduler can order timestamps safely.
pub trait EventSource {
    /// Earliest Next Timestamp (ENT): no logical event may arrive at a smaller timestamp.
    fn ent(&self) -> Time;

    /// The timestamp of the earliest event that the source holds.
    fn next_event_timestamp(&self) -> Option<Time>;

    /// The promise of the source's sender: the source receives no event that was sent for a
    /// smaller timestamp. `FOREVER` for a source that has no sender.
    fn remote_ent(&self) -> Time {
        Time::FOREVER
    }

    /// How long the node waits on the wall clock for the source's sender before it handles a
    /// timestamp that the sender may still send for; `None` is without limit.
    fn maxwait(&self) -> Option<Time> {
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
