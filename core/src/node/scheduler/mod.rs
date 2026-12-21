//! The scheduler of one node. It moves the node to its next timestamp once every sender has
//! promised a later one or the sender's maxwait is over (`timestamps`), runs the tasks that the
//! timestamp's events wake (`run`), and takes part in the app's shutdown (`shutdown`).

mod event;
mod run;
mod shutdown;
#[cfg(test)]
mod testing;
mod timestamps;

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::rc::Rc;
use std::time::Instant;

use super::ExecutionMode;
use super::alarms::Alarms;
use super::foreign::ForeignSource;
use crate::plugin::Plugin;
use crate::runtime::{Runtime, TaskId};
use crate::time::Time;
pub use event::{EventSink, EventSource};
use shutdown::{Request, Stage};

/// What a plugin supplied to a node in place of its spawned futures and of the shutdown of its
/// app. The values and the closings that it supplied are on the node's channels.
#[derive(Default)]
pub(crate) struct SuppliedEvents {
    /// The result of each spawn that has one, by the number of the spawn, with the timestamp
    /// at which the node handles it.
    pub(crate) results: HashMap<usize, (Time, Vec<u8>)>,
    pub(crate) shutdown_timestamp: Option<Time>,
}

/// Owns the node's clock, event sources, outputs, and task scheduling decisions.
pub struct NodeScheduler {
    pub(crate) runtime: Rc<Runtime>,
    now: Cell<Time>,
    start_time: Cell<Instant>,
    event_sources: RefCell<Vec<Rc<dyn EventSource>>>,
    event_sinks: RefCell<Vec<Rc<dyn EventSink>>>,
    /// Prevents further output changes after the current timestamp's frame is sent.
    timestamp_complete: Cell<bool>,
    /// True if the current timestamp follows from a physical event, which no promise of the
    /// node covered.
    pub(crate) is_physical: Cell<bool>,
    foreign: Rc<ForeignSource>,
    pub(super) alarms: Rc<Alarms>,
    pub(crate) execution_mode: Cell<ExecutionMode>,
    /// Outputs close after all user tasks finish.
    user_tasks: RefCell<Vec<TaskId>>,
    /// Ends the run loop without completing the current timestamp.
    pub(super) aborted: Cell<bool>,
    shutdown: Cell<Stage>,
    /// Runs once when the node shuts down, with the app or on its own.
    pub(crate) shutdown_function: RefCell<Option<Box<dyn FnOnce()>>>,
    /// Carries the node's shutdown request and its delay to the coordinator.
    pub(crate) shutdown_request: RefCell<Option<Request>>,
    /// The plugins of the node, in the order in which they were added.
    pub(crate) plugins: RefCell<Vec<Box<dyn Plugin>>>,
    /// Set at the start of a node whose events a plugin supplies.
    pub(crate) supplied_events: RefCell<Option<SuppliedEvents>>,
    /// The number of calls of `Node::spawn`.
    pub(crate) spawn_count: Cell<usize>,
    /// Whether the node has finished on its own or shut down. What arrives from then on is not
    /// an event of the node.
    pub(crate) has_finished: Cell<bool>,
}

impl NodeScheduler {
    pub fn new(runtime: Rc<Runtime>) -> Self {
        let foreign = Rc::new(ForeignSource::new());
        let alarms = Rc::new(Alarms::new());
        Self {
            runtime,
            now: Cell::new(Time::ZERO),
            start_time: Cell::new(Instant::now()),
            event_sources: RefCell::new(vec![foreign.clone(), alarms.clone()]),
            event_sinks: RefCell::new(Vec::new()),
            timestamp_complete: Cell::new(true),
            is_physical: Cell::new(false),
            foreign,
            alarms,
            execution_mode: Cell::new(ExecutionMode::default()),
            user_tasks: RefCell::new(Vec::new()),
            aborted: Cell::new(false),
            shutdown: Cell::new(Stage::Running),
            shutdown_function: RefCell::new(None),
            shutdown_request: RefCell::new(None),
            plugins: RefCell::new(Vec::new()),
            supplied_events: RefCell::new(None),
            spawn_count: Cell::new(0),
            has_finished: Cell::new(false),
        }
    }

    /// Call the hook of an event of the node on each plugin, in the order in which the plugins
    /// were added. A node that has finished has no further event, and calls no hook.
    pub(crate) fn call_plugins(&self, hook: impl Fn(&mut dyn Plugin)) {
        if self.has_finished.get() {
            return;
        }
        for plugin in self.plugins.borrow_mut().iter_mut() {
            hook(plugin.as_mut());
        }
    }

    /// The timestamp at which a plugin shuts the node down, if one does.
    pub(crate) fn supplied_shutdown_timestamp(&self) -> Option<Time> {
        let supplied_events = self.supplied_events.borrow();
        supplied_events.as_ref()?.shutdown_timestamp
    }

    pub fn now(&self) -> Time {
        self.now.get()
    }

    pub fn physical_now(&self) -> Time {
        Time::new(self.start_time.get().elapsed().as_nanos() as i64)
    }

    /// True if the current timestamp's frame has been sent.
    pub fn timestamp_complete(&self) -> bool {
        self.timestamp_complete.get()
    }

    /// Choose a physical timestamp at wall-clock time or the next microstep, whichever is later.
    pub fn mint_physical_timestamp(&self) -> Time {
        self.physical_now().max(self.now().next_microstep())
    }

    pub(crate) fn add_source(&self, source: Rc<dyn EventSource>) {
        self.event_sources.borrow_mut().push(source);
    }

    /// Stop waiting for a source and drop the events that it holds.
    pub(crate) fn remove_source(&self, source: &Rc<impl EventSource>) {
        let mut sources = self.event_sources.borrow_mut();
        sources.retain(|kept| !std::ptr::addr_eq(Rc::as_ptr(kept), Rc::as_ptr(source)));
    }

    /// Register an output sink to receive each completed timestamp's frame.
    pub(crate) fn add_sink(&self, sink: Rc<dyn EventSink>) {
        self.event_sinks.borrow_mut().push(sink);
    }

    /// Reset the wall-clock origin after node registration completes.
    pub(crate) fn start_clock(&self) {
        self.start_time.set(Instant::now());
    }

    /// Spawn a user task and track it for node shutdown.
    pub(crate) fn spawn_user_task(&self, task: impl Future<Output = ()> + 'static) -> TaskId {
        let task = self.runtime.spawn_user_task(task);
        self.user_tasks.borrow_mut().push(task);
        task
    }

    /// Remove finished user tasks and report whether none remain.
    fn user_tasks_finished(&self) -> bool {
        let mut tasks = self.user_tasks.borrow_mut();
        tasks.retain(|task| !self.runtime.finished(*task));
        tasks.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{MS, S};

    #[test]
    fn a_physical_timestamp_behind_the_node_is_the_timestamp_right_after_now() {
        let scheduler = NodeScheduler::fast_forward();
        scheduler.advance_to(5 * S); // Logical time runs ahead of the wall clock.
        assert_eq!(
            scheduler.mint_physical_timestamp(),
            (5 * S).next_microstep()
        );
    }

    #[test]
    fn physical_now_runs_on_the_wall_clock() {
        let scheduler = NodeScheduler::fast_forward();
        scheduler.start_clock();
        let first = scheduler.physical_now();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = scheduler.physical_now();
        assert!(second >= first + 2 * MS, "{second} < {first} + 2ms");
        // Elapsed wall-clock time does not advance logical time.
        assert_eq!(scheduler.now(), Time::ZERO);
    }
}
