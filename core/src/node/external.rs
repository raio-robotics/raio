//! External futures: futures that run on worker threads, in parallel with the node's thread.
//!
//! `ExternalTask::start` sends a future to the worker threads. An internal task of the node
//! receives the future's output and stores it for the `ExternalTask`, which the caller awaits.
//! The awaiting task gets the output at a physical timestamp, or at the timestamp of a
//! `ScheduledOutput` if `Node::spawn_logical` scheduled one.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use futures::FutureExt;
use futures::channel::oneshot;

use super::worker_threads::WORKER_THREADS;
use super::{EventSource, NodeScheduler};
use crate::runtime::{Runtime, WakeKind};
use crate::time::Time;

/// The timestamp that `Node::spawn_logical` scheduled for the output of an external future.
pub(super) struct ScheduledOutput {
    timestamp: Time,
    /// The output inherits the physical origin of the timestamp that spawned its future.
    is_physical: bool,
    /// True once the node has the output. The node stays before the timestamp until then.
    is_received: Cell<bool>,
    /// Wakes the task that awaits the output.
    awaiting_task_waker: RefCell<Option<Waker>>,
}

/// The scheduled outputs whose timestamps the node has not reached.
#[derive(Default)]
pub(super) struct ScheduledOutputs {
    /// Weak references let dropping an `ExternalTask` end the node's wait for its output.
    outputs: RefCell<Vec<Weak<ScheduledOutput>>>,
}

impl ScheduledOutputs {
    /// Schedule an output for `timestamp`; the node waits for it while the returned handle lives.
    pub(super) fn add(&self, timestamp: Time, is_physical: bool) -> Rc<ScheduledOutput> {
        let scheduled_output = Rc::new(ScheduledOutput {
            timestamp,
            is_physical,
            is_received: Cell::new(false),
            awaiting_task_waker: RefCell::new(None),
        });
        let mut outputs = self.outputs.borrow_mut();
        outputs.push(Rc::downgrade(&scheduled_output));
        scheduled_output
    }

    /// Return the earliest timestamp among the outputs matching `filter`.
    fn earliest_timestamp(&self, filter: impl Fn(&ScheduledOutput) -> bool) -> Option<Time> {
        self.outputs
            .borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|output| filter(output))
            .map(|output| output.timestamp)
            .min()
    }
}

impl EventSource for ScheduledOutputs {
    fn ent(&self) -> Time {
        // An output that the node has not received limits the node itself, whatever its origin.
        self.earliest_timestamp(|output| !output.is_physical || !output.is_received.get())
            .unwrap_or(Time::FOREVER)
    }

    fn next_event_timestamp(&self) -> Option<Time> {
        let next_timestamp = self.earliest_timestamp(|_| true)?;
        let missing_timestamp = self.earliest_timestamp(|output| !output.is_received.get());
        // With no event reported, the ENT keeps the node before the missing output's timestamp.
        missing_timestamp
            .is_none_or(|missing_timestamp| next_timestamp < missing_timestamp)
            .then_some(next_timestamp)
    }

    fn wake_wakers(&self, time: Time) -> bool {
        let mut is_physical = false;
        // An output whose timestamp the node has reached is an event no longer, even if no task
        // has awaited it.
        self.outputs.borrow_mut().retain(|weak_output| {
            let Some(output) = weak_output.upgrade() else {
                return false;
            };
            if output.timestamp > time {
                return true;
            }
            is_physical |= output.is_physical;
            if let Some(waker) = output.awaiting_task_waker.take() {
                waker.wake();
            }
            false
        });
        is_physical
    }
}

/// A future that runs on a worker thread. Awaiting this gives the future's output at a physical
/// timestamp, or at the logical timestamp that `Node::spawn_logical` scheduled. A panic of the
/// future fails the node, and so does a future that is pending when nothing can wake it.
pub struct ExternalTask<T> {
    scheduler: Rc<NodeScheduler>,
    /// The future's output, once the node has received it.
    output: Rc<RefCell<Option<T>>>,
    /// Wakes the task that awaits an output with no scheduled timestamp.
    awaiting_task_waker: Rc<RefCell<Option<Waker>>>,
    scheduled_output: Option<Rc<ScheduledOutput>>,
}

impl<T: Send + 'static> ExternalTask<T> {
    /// Start `future` on a worker thread. Tasks get its output at the timestamp of
    /// `scheduled_output`, or at a physical timestamp if there is none.
    pub(super) fn start(
        scheduler: &Rc<NodeScheduler>,
        future: impl Future<Output = T> + Send + 'static,
        scheduled_output: Option<Rc<ScheduledOutput>>,
    ) -> Self {
        let (outcome_sender, outcome_receiver) = oneshot::channel();
        WORKER_THREADS.spawn(async move {
            let outcome = AssertUnwindSafe(future).catch_unwind().await;
            // The receiver is gone once the node has ended.
            let _ = outcome_sender.send(outcome);
        });
        let external_task = Self {
            scheduler: scheduler.clone(),
            output: Rc::default(),
            awaiting_task_waker: Rc::default(),
            scheduled_output,
        };
        let output = external_task.output.clone();
        let awaiting_task_waker = external_task.awaiting_task_waker.clone();
        let scheduled_output = external_task.scheduled_output.as_ref().map(Rc::downgrade);
        // The node receives the outcome in a task of its own, so that a panic fails the node
        // even if the `ExternalTask` is dropped.
        scheduler.runtime.spawn_internal(async move {
            // The worker threads drop a future that waits once nothing holds its waker.
            let outcome = outcome_receiver.await;
            match outcome.expect("an external future is pending and nothing can wake it") {
                Ok(future_output) => *output.borrow_mut() = Some(future_output),
                Err(panic_payload) => std::panic::resume_unwind(panic_payload),
            }
            if let Some(scheduled_output) = scheduled_output.and_then(|weak| weak.upgrade()) {
                scheduled_output.is_received.set(true);
            }
            if let Some(waker) = awaiting_task_waker.take() {
                waker.wake();
            }
        });
        external_task
    }
}

impl<T> Future for ExternalTask<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(scheduled_output) = &self.scheduled_output {
            if self.scheduler.now() < scheduled_output.timestamp {
                let waker = Runtime::waker(cx, WakeKind::Resume);
                *scheduled_output.awaiting_task_waker.borrow_mut() = Some(waker);
                return Poll::Pending;
            }
            let output = self.output.take();
            return Poll::Ready(output.expect("the node passed an output it has not received"));
        }
        if self.output.borrow().is_none() {
            // The output arrives from a worker thread, so its wake asks for a physical timestamp.
            let waker = Runtime::waker(cx, WakeKind::Physical);
            *self.awaiting_task_waker.borrow_mut() = Some(waker);
            return Poll::Pending;
        }
        if !self.scheduler.is_physical() {
            // The node had the output before the task awaited it. The task still takes it at a
            // physical timestamp, because the output came from outside the node.
            self.scheduler.defer(Runtime::current_task(cx));
            return Poll::Pending;
        }
        Poll::Ready(self.output.take().unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::S;

    #[test]
    fn an_output_that_the_node_has_not_received_keeps_the_node_before_its_timestamp() {
        let scheduled_outputs = ScheduledOutputs::default();
        // An output of physical origin limits the node too.
        let missing_output = scheduled_outputs.add(2 * S, true);
        let later_output = scheduled_outputs.add(3 * S, false);
        later_output.is_received.set(true);
        assert_eq!(scheduled_outputs.next_event_timestamp(), None);
        assert_eq!(scheduled_outputs.ent(), 2 * S);

        // A received output before the missing one is still an event.
        let earlier_output = scheduled_outputs.add(1 * S, false);
        earlier_output.is_received.set(true);
        assert_eq!(scheduled_outputs.next_event_timestamp(), Some(1 * S));
        drop(earlier_output);

        missing_output.is_received.set(true);
        assert_eq!(scheduled_outputs.next_event_timestamp(), Some(2 * S));
        // A received physical output does not limit the ENT.
        assert_eq!(scheduled_outputs.ent(), 3 * S);
    }

    #[test]
    fn a_dropped_output_no_longer_limits_the_node() {
        let scheduled_outputs = ScheduledOutputs::default();
        drop(scheduled_outputs.add(1 * S, false));
        assert_eq!(scheduled_outputs.next_event_timestamp(), None);
        assert_eq!(scheduled_outputs.ent(), Time::FOREVER);
    }

    #[test]
    fn an_output_whose_timestamp_the_node_reached_is_not_reported_again() {
        let scheduled_outputs = ScheduledOutputs::default();
        let physical_output = scheduled_outputs.add(1 * S, true);
        physical_output.is_received.set(true);
        // The output marks its timestamp physical.
        assert!(scheduled_outputs.wake_wakers(1 * S));
        assert_eq!(scheduled_outputs.next_event_timestamp(), None);
    }
}
