//! A node: the handle that its tasks hold, and the scheduler that orders its events by timestamp.

mod alarms;
mod foreign;
mod scheduler;

use std::future::Future;
use std::rc::Rc;
use std::task::Poll;

use crate::app::ExternalTask;
use crate::runtime::{Runtime, WakeKind};
use crate::serializer::Payload;
use crate::time::Time;
pub(crate) use scheduler::SuppliedEvents;
pub use scheduler::{EventSink, EventSource, NodeScheduler};

/// Identifies a process of an app. The coordinator is 0, and the nodes count from 1 in the order
/// in which the app has them.
pub type NodeId = usize;

/// Provides user tasks with the node's clock and waiting operations.
///
/// A task cannot ask whether the current timestamp came from the wall clock:
///
/// ```compile_fail
/// fn is_physical(node: &raio::app::Node) -> bool {
///     node.is_physical()
/// }
/// ```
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

    /// True if the current timestamp's frame has been sent.
    pub fn timestamp_complete(&self) -> bool {
        self.scheduler.timestamp_complete()
    }

    /// Run a future on a worker thread of the process, in parallel with the node's tasks. The
    /// future starts at once. The worker thread only polls it, and provides no runtime of an
    /// async library. A panic of the future fails the node.
    ///
    /// The future and its result are `Send + 'static`, so the future cannot hold a port or the
    /// `Node`:
    ///
    /// ```compile_fail
    /// fn spawn_with_the_node(node: std::rc::Rc<raio::app::Node>) {
    ///     let held = node.clone();
    ///     drop(node.spawn(async move { held.now() }));
    /// }
    /// ```
    pub fn spawn<T: Payload + Send>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> ExternalTask<T> {
        ExternalTask::start(&self.scheduler, future)
    }

    /// Start another task of this node, on the node's thread.
    pub fn spawn_internal(&self, task: impl Future<Output = ()> + 'static) {
        self.scheduler.spawn_user_task(task);
    }

    /// Stop running the node as soon as the current poll returns.
    pub fn abort(&self) {
        self.scheduler.aborted.set(true);
    }

    /// Ask every node of the app to shut down one microstep after the current timestamp of
    /// this node. The app shuts down later if another node is at or past that timestamp when
    /// the coordinator asks it, as a node with events of its own, such as a timer, can be.
    pub fn request_shutdown(&self) {
        let timestamp = self.scheduler.now().next_microstep();
        self.scheduler.request_shutdown_at(timestamp, false);
    }

    /// Ask every node of the app to shut down `delay` after the current timestamp of this node.
    /// The app shuts down later, with a warning on the standard error, if another node is at or
    /// past that timestamp when the coordinator asks it. A node that the wall clock paces is not,
    /// if `delay` is longer than the time by which this node is behind its wall clock plus the
    /// time that the request takes to reach every node.
    pub fn request_shutdown_after(&self, delay: Time) {
        assert!(delay > Time::ZERO, "a shutdown needs a positive delay");
        let timestamp = self.scheduler.now() + delay;
        self.scheduler.request_shutdown_at(timestamp, true);
    }

    /// Wait for a logical duration and return the timestamp at which it ends.
    pub async fn wait(&self, duration: Time) -> Time {
        assert!(duration > Time::ZERO, "wait needs a positive duration");
        let target = self.scheduler.now() + duration;
        let alarm = self
            .scheduler
            .alarms
            .set(target, self.scheduler.is_physical.get());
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

    /// Await a future and request physical resumption, including when it was already complete.
    pub async fn await_physical<F: Future>(&self, future: F) -> F::Output {
        let output = future.await;
        let mut deferred = false;
        std::future::poll_fn(|cx| {
            if deferred {
                return Poll::Ready(());
            }
            deferred = true;
            self.scheduler.defer(Runtime::current_task(cx));
            Poll::Pending
        })
        .await;
        output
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
