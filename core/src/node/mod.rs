//! A node: the handle that its tasks hold, and the scheduler that orders its events by timestamp.

mod alarms;
mod external;
mod foreign;
mod scheduler;
mod worker_threads;

use std::future::Future;
use std::rc::Rc;
use std::task::Poll;

use crate::runtime::{Runtime, WakeKind};
use crate::time::Time;
pub use external::ExternalTask;
pub use scheduler::{EventSink, EventSource, NodeScheduler};

/// Identifies a process of an app. The coordinator is 0, and the nodes count from 1 in the order
/// in which the app has them.
pub type NodeId = usize;

/// Provides user tasks with the node's clock and waiting operations.
pub struct Node {
    pub(crate) scheduler: Rc<NodeScheduler>,
}

impl Node {
    /// The node's current timestamp.
    pub fn now(&self) -> Time {
        self.scheduler.now()
    }

    /// The wall-clock time since the node started.
    pub fn physical_now(&self) -> Time {
        self.scheduler.physical_now()
    }

    /// True if the current timestamp was caused by a physical event.
    pub fn is_physical(&self) -> bool {
        self.scheduler.is_physical()
    }

    /// True if the current timestamp's frame has been sent.
    pub fn timestamp_complete(&self) -> bool {
        self.scheduler.timestamp_complete()
    }

    /// Start a future on a worker thread, where it runs in parallel with the node's tasks. The
    /// task that awaits the returned `ExternalTask` gets the output at a physical timestamp. A
    /// panic of the future fails the node, whether or not a task awaits it.
    pub fn spawn<F>(&self, future: F) -> ExternalTask<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        ExternalTask::start(&self.scheduler, future, None)
    }

    /// Start a future on a worker thread, as `spawn` does. The task that awaits the returned
    /// `ExternalTask` gets the output at the logical timestamp `delay` after the current one,
    /// however long the future takes. The node stays before that timestamp until it has the
    /// output, unless the `ExternalTask` is dropped.
    pub fn spawn_logical<F>(&self, future: F, delay: Time) -> ExternalTask<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        assert!(delay > Time::ZERO, "spawn_logical needs a positive delay");
        let output_timestamp = self.scheduler.now() + delay;
        let is_physical = self.scheduler.is_physical();
        let scheduled_outputs = &self.scheduler.scheduled_outputs;
        let scheduled_output = scheduled_outputs.add(output_timestamp, is_physical);
        ExternalTask::start(&self.scheduler, future, Some(scheduled_output))
    }

    /// Start a future as another user task on the node's thread.
    pub fn spawn_internal(&self, task: impl Future<Output = ()> + 'static) {
        self.scheduler.spawn(task);
    }

    /// Stop running the node as soon as the current poll returns.
    pub fn abort(&self) {
        self.scheduler.aborted.set(true);
    }

    /// Ask every node of the app to shut down a microstep after the latest of their current
    /// timestamps.
    pub fn request_shutdown(&self) {
        self.request_shutdown_after(Time::ZERO.next_microstep());
    }

    /// Ask every node of the app to shut down `delay` after the latest of their current timestamps.
    pub fn request_shutdown_after(&self, delay: Time) {
        assert!(delay > Time::ZERO, "a shutdown needs a positive delay");
        self.scheduler.request_shutdown(delay);
    }

    /// Wait for a logical duration and return the timestamp at which it ends.
    pub async fn wait(&self, duration: Time) -> Time {
        assert!(duration > Time::ZERO, "wait needs a positive duration");
        let target = self.scheduler.now() + duration;
        let alarm = self
            .scheduler
            .alarms
            .set(target, self.scheduler.is_physical());
        std::future::poll_fn(|cx| {
            if self.scheduler.now() >= target {
                return Poll::Ready(());
            }
            *alarm.waker.borrow_mut() = Some(Runtime::waker(cx, WakeKind::Resume));
            Poll::Pending
        })
        .await;
        self.scheduler.now()
    }
}

/// Controls whether logical execution waits for the wall clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Execute each safe timestamp once physical time reaches it.
    #[default]
    Realtime,
    /// Execute safe timestamps without wall-clock delays; I/O and ENT promises still apply.
    FastForward,
}
