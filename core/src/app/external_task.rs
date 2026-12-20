//! A future that a node runs on a worker thread. Its result comes back to the node as the one
//! value of a channel of its own, so the node handles a late result as it handles a late value
//! of a connection.

use std::cell::Cell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures::channel::oneshot;
use futures::executor::block_on;

use super::port::InputChannel;
use crate::node::{EventSource, NodeScheduler};
use crate::serializer::Payload;
use crate::time::Time;
use crate::worker_threads::PROCESS_WORKER_THREADS;

/// Why a spawn refuses its options. The Python binding raises these as `ValueError`s.
#[doc(hidden)]
pub mod spawn_refusal {
    pub const PHYSICAL_WITH_OPTION: &str = "a physical spawn takes no return_after and no maxwait";
    pub const NEGATIVE_RETURN_AFTER: &str = "return_after needs a Time of zero or more";
    pub const NEGATIVE_MAXWAIT: &str = "maxwait needs a Time of zero or more";
}

const OPTION_AFTER_AWAIT: &str =
    "the options of an `ExternalTask` are given at the call, before the task awaits anything";

/// The result of an `ExternalTask`, as an event source of its node.
struct ResultSource<T> {
    /// Holds the result from its arrival until the awaiting task takes it. Until the result
    /// arrives, the promise of the channel's sender is the timestamp of the result; `FOREVER`
    /// for a physical result, which has no timestamp in advance. The maxwait of the channel is
    /// that of the spawn.
    channel: InputChannel<Cell<Option<T>>>,
    /// Whether the timestamp of the call came from the wall clock. The node promised its
    /// receivers nothing about what follows from such a timestamp.
    is_call_physical: bool,
    /// Whether the result gets the wall clock at its arrival as its timestamp.
    is_physical: Cell<bool>,
    has_return_after: Cell<bool>,
    /// Whether the task that made the call has awaited since. From then on the node waits for
    /// the result by the options, which can no longer change.
    has_caller_awaited: Cell<bool>,
}

impl<T> EventSource for ResultSource<T> {
    fn ent(&self) -> Time {
        match self.is_call_physical {
            true => Time::FOREVER,
            false => self.channel.ent(),
        }
    }

    fn next_event_timestamp(&self) -> Option<Time> {
        self.channel.next_event_timestamp()
    }

    fn earliest_arrival(&self) -> Time {
        self.channel.earliest_arrival()
    }

    fn maxwait_at(&self, timestamp: Time) -> Option<Time> {
        // The wait is over once the wall clock has reached the timestamp of the result plus the
        // maxwait, also at each later timestamp.
        let result_timestamp = self.channel.remote_ent.get();
        let wait_end = result_timestamp + self.channel.maxwait.get()?;
        Some((wait_end - timestamp).max(Time::ZERO))
    }

    fn wake_wakers(&self, time: Time) -> bool {
        self.channel.wake_wakers(time)
    }
}

/// The result of a future that runs on a worker thread, which `Node::spawn` returns. Awaiting
/// it gives the result; dropping it ends the node's wait for the result.
///
/// The result is for the timestamp of the call, or `return_after` later. The node handles that
/// timestamp, or a later one, only once it has the result or the wall clock has reached the
/// timestamp plus `maxwait`. A task that awaits a result that is on time continues at exactly
/// that timestamp. The node handles a late result one microstep after its current timestamp.
///
/// The options are given at the call, before the task awaits anything.
#[must_use = "dropping an `ExternalTask` gives up its result"]
pub struct ExternalTask<T> {
    result_source: Rc<ResultSource<T>>,
    scheduler: Rc<NodeScheduler>,
}

impl<T: Payload + Send> ExternalTask<T> {
    /// Start `future` on a worker thread, and bring its result to the node of `scheduler`.
    pub(crate) fn start(
        scheduler: &Rc<NodeScheduler>,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Self {
        let spawn = scheduler.spawn_count.get();
        scheduler.spawn_count.set(spawn + 1);
        let result_source = Rc::new(ResultSource {
            channel: InputChannel::new(),
            is_call_physical: scheduler.is_physical.get(),
            is_physical: Cell::new(false),
            has_return_after: Cell::new(false),
            has_caller_awaited: Cell::new(false),
        });
        // A result for the timestamp of the call is on time until the node delivers the results
        // for that timestamp.
        result_source.channel.handled_timestamp.set(Time::NEVER);
        result_source.channel.remote_ent.set(scheduler.now());
        scheduler.add_source(result_source.clone());
        let external_task = Self {
            result_source: result_source.clone(),
            scheduler: scheduler.clone(),
        };
        if let Some(supplied_events) = &*scheduler.supplied_events.borrow() {
            // A plugin supplies the result: the future does not run, and the node does not
            // wait. A spawn without a supplied result never gets one.
            result_source.channel.remote_ent.set(Time::FOREVER);
            if let Some((timestamp, value)) = supplied_events.results.get(&spawn) {
                let result = Cell::new(Some(T::default_serializer().deserialize(value)));
                let channel = &result_source.channel;
                channel.queue_at(*timestamp, *timestamp, result, false);
            }
            return external_task;
        }

        let (outcome_sender, outcome_receiver) = oneshot::channel();
        PROCESS_WORKER_THREADS.run(Box::new(move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| block_on(future)));
            // No receiver is left once the node has ended.
            let _ = outcome_sender.send(outcome);
        }));

        let weak_result_source = Rc::downgrade(&result_source);
        let node_scheduler = scheduler.clone();
        scheduler.runtime.spawn_system_task(async move {
            // This task first runs when the task that made the call awaits.
            if let Some(result_source) = weak_result_source.upgrade() {
                result_source.has_caller_awaited.set(true);
            }
            let outcome = outcome_receiver.await;
            let result = outcome
                .expect("a worker thread runs every future to its end")
                .unwrap_or_else(|panic| resume_unwind(panic));
            // The result of a dropped `ExternalTask` has no task to go to. An interrupted node
            // no longer waits for a result, and has handled the timestamp of one that arrives
            // from then on.
            let Some(result_source) = weak_result_source.upgrade() else {
                return;
            };
            if node_scheduler.is_interrupted_or_shut_down() {
                return;
            }
            let has_plugins = !node_scheduler.plugins.borrow().is_empty();
            let value = has_plugins.then(|| T::default_serializer().serialize(&result));
            let (channel, result) = (&result_source.channel, Cell::new(Some(result)));
            let timestamp = if result_source.is_physical.get() {
                channel.push_physical(node_scheduler.mint_physical_timestamp(), result)
            } else {
                let result_timestamp = channel.remote_ent.get();
                let timestamp =
                    channel.push(result_timestamp, result, result_source.is_call_physical);
                channel.update_remote_ent(Time::FOREVER);
                timestamp
            };
            if let Some(value) = value {
                node_scheduler.call_plugins(|plugin| plugin.on_result(spawn, timestamp, &value));
            }
        });
        external_task
    }
}

impl<T> ExternalTask<T> {
    /// Give the result the timestamp of the call plus `return_after`, which keeps the microstep
    /// of the call.
    pub fn return_after(self, return_after: Time) -> Self {
        let is_valid = return_after >= Time::ZERO;
        assert!(is_valid, "{}", spawn_refusal::NEGATIVE_RETURN_AFTER);
        self.assert_takes_option(self.result_source.is_physical.get());
        // The task has not awaited since the call, so the node is at the timestamp of the call.
        let result_timestamp = self.scheduler.now().delayed_by(return_after);
        // A node does not wait for a result that a plugin supplies.
        if self.scheduler.supplied_events.borrow().is_none() {
            self.result_source.channel.remote_ent.set(result_timestamp);
        }
        self.result_source.has_return_after.set(true);
        self
    }

    /// Let the node handle the timestamp of the result, or a later one, without the result once
    /// the wall clock has reached that timestamp plus `maxwait`. Without a maxwait the node
    /// waits without limit.
    pub fn maxwait(self, maxwait: Time) -> Self {
        let is_valid = maxwait >= Time::ZERO;
        assert!(is_valid, "{}", spawn_refusal::NEGATIVE_MAXWAIT);
        self.assert_takes_option(self.result_source.is_physical.get());
        self.result_source.channel.maxwait.set(Some(maxwait));
        self
    }

    /// Give the result the node's wall clock at its arrival as its timestamp, like a value of an
    /// action. The node never waits for the result, and the result is never late.
    pub fn physical(self) -> Self {
        let result_source = &self.result_source;
        let has_option =
            result_source.has_return_after.get() || result_source.channel.maxwait.get().is_some();
        self.assert_takes_option(has_option);
        result_source.is_physical.set(true);
        result_source.channel.remote_ent.set(Time::FOREVER);
        self
    }

    /// Panic unless the spawn can take an option now. `is_physical_with_option` tells whether
    /// the option would make a physical spawn with a `return_after` or a `maxwait`.
    fn assert_takes_option(&self, is_physical_with_option: bool) {
        let refusal = spawn_refusal::PHYSICAL_WITH_OPTION;
        assert!(!is_physical_with_option, "{refusal}");
        let has_caller_awaited = self.result_source.has_caller_awaited.get();
        assert!(!has_caller_awaited, "{OPTION_AFTER_AWAIT}");
    }
}

impl<T> Future for ExternalTask<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        // The result is the first value that the node handles on the channel.
        let handled = self.result_source.channel.poll_wait(Time::NEVER, cx);
        handled.map(|result| result.unwrap().0.take().unwrap())
    }
}

impl<T> Drop for ExternalTask<T> {
    fn drop(&mut self) {
        self.scheduler.remove_source(&self.result_source);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;
    use crate::driver::Timer;
    use crate::node::Node;
    use crate::time::{HOUR, MINUTE, MS, S};

    /// What the tasks of a node saw, each with the timestamp at which the task saw it.
    type Log = Rc<RefCell<Vec<(&'static str, Time)>>>;

    fn node_and_log(scheduler: &Rc<NodeScheduler>) -> (Rc<Node>, Log) {
        let node = Node {
            scheduler: scheduler.clone(),
        };
        (Rc::new(node), Log::default())
    }

    /// Spawn a task that waits for `duration` and logs the timestamp at which the wait ends.
    fn log_timer(node: &Rc<Node>, log: &Log, duration: Time) {
        let (node, log) = (node.clone(), log.clone());
        node.clone().spawn_internal(async move {
            let ended_at = node.wait(duration).await;
            log.borrow_mut().push(("timer", ended_at));
        });
    }

    /// Run a future on a worker thread that returns 7 once the returned sender is used.
    fn spawn_until_released(node: &Node) -> (oneshot::Sender<()>, ExternalTask<i64>) {
        let (release_sender, release_receiver) = oneshot::channel();
        let external_task = node.spawn(async move {
            release_receiver.await.unwrap();
            7
        });
        (release_sender, external_task)
    }

    /// Work that takes long enough for a node that does not wait for it to go on.
    async fn slow_work() -> i64 {
        std::thread::sleep(Duration::from_millis(30));
        7
    }

    #[test]
    fn a_spawned_future_starts_at_the_call_and_not_when_its_result_is_awaited() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, _) = node_and_log(&scheduler);
        scheduler.run_user(async move {
            let (started_sender, started_receiver) = mpsc::channel();
            let external_task = node.spawn(async move { started_sender.send(()).unwrap() });
            started_receiver.recv().unwrap(); // The task has not awaited the result yet.
            external_task.await;
        });
    }

    #[test]
    fn a_result_is_for_the_timestamp_of_the_call_plus_return_after_with_the_same_microstep() {
        let scheduler = NodeScheduler::fast_forward();
        scheduler.advance_to((5 * S).next_microstep());
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            assert_eq!(node.spawn(slow_work()).return_after(10 * MS).await, 7);
            task_log.borrow_mut().push(("result", node.now()));
        });
        assert_eq!(log.borrow()[0].1.to_string(), "(5010ms, 1)");
    }

    #[test]
    fn the_node_stays_at_the_timestamp_of_the_call_until_the_result_arrives() {
        // The wall clock is past every timestamp of the test, so only the result holds the node.
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        log_timer(&node, &log, 1 * MS);
        let task_log = log.clone();
        scheduler.run_user(async move {
            node.spawn(slow_work()).await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        assert_eq!(*log.borrow(), [("result", Time::ZERO), ("timer", 1 * MS)]);
    }

    #[test]
    fn the_node_handles_the_timestamp_of_a_result_only_once_it_has_the_result() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        log_timer(&node, &log, 5 * MS);
        log_timer(&node, &log, 20 * MS);
        let task_log = log.clone();
        scheduler.run_user(async move {
            let (release_sender, external_task) = spawn_until_released(&node);
            let external_task = external_task.return_after(10 * MS);
            // The node handles the timestamps before the one of the result without the result.
            node.wait(5 * MS).await;
            release_sender.send(()).unwrap();
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        let expected = [("timer", 5 * MS), ("result", 10 * MS), ("timer", 20 * MS)];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    fn a_result_that_arrives_before_its_maxwait_is_over_is_on_time() {
        // The wall clock is past the timestamps of both results, and their maxwait is not over.
        let scheduler = NodeScheduler::realtime(30 * MINUTE);
        let (node, log) = node_and_log(&scheduler);
        log_timer(&node, &log, 1 * MS);
        log_timer(&node, &log, 20 * MS);
        let task_log = log.clone();
        scheduler.run_user(async move {
            node.spawn(slow_work()).maxwait(HOUR).await;
            task_log.borrow_mut().push(("result", node.now()));
            let external_task = node.spawn(slow_work());
            external_task.return_after(10 * MS).maxwait(HOUR).await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        let expected = [
            ("result", Time::ZERO),
            ("timer", 1 * MS),
            ("result", 10 * MS),
            ("timer", 20 * MS),
        ];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    fn the_node_goes_on_without_a_result_once_its_maxwait_is_over_and_handles_it_late() {
        // The wall clock is past the timestamp of the result plus its maxwait.
        let scheduler = NodeScheduler::realtime(3 * HOUR);
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            let (release_sender, external_task) = spawn_until_released(&node);
            let external_task = external_task.return_after(10 * MS).maxwait(HOUR);
            let ended_at = node.wait(20 * MS).await;
            task_log.borrow_mut().push(("timer", ended_at));
            release_sender.send(()).unwrap();
            assert_eq!(external_task.await, 7);
            task_log.borrow_mut().push(("result", node.now()));
        });
        // The node handles the late result one microstep after its current timestamp.
        let expected = [("timer", 20 * MS), ("result", (20 * MS).next_microstep())];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    fn without_return_after_and_maxwait_a_result_is_on_time_while_the_node_handles_the_call() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            node.wait(1 * S).await;
            let external_task = node.spawn(async { 7 }).maxwait(Time::ZERO);
            // The task still runs at 1s when the result arrives.
            std::thread::sleep(Duration::from_millis(400));
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        assert_eq!(*log.borrow(), [("result", 1 * S)]);
    }

    #[test]
    fn the_node_handles_the_results_for_one_timestamp_together_once_all_have_arrived() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, log) = node_and_log(&scheduler);
        let slow_external_task = node.spawn(slow_work());
        let fast_external_task = node.spawn(async { 7 });
        let (slow_node, slow_log) = (node.clone(), log.clone());
        node.spawn_internal(async move {
            slow_external_task.await;
            slow_log.borrow_mut().push(("slow result", slow_node.now()));
        });
        let fast_log = log.clone();
        scheduler.run_user(async move {
            fast_external_task.await;
            fast_log.borrow_mut().push(("fast result", node.now()));
        });
        // The tasks continue in the order in which they were spawned, not in that of the results.
        let expected = [("slow result", Time::ZERO), ("fast result", Time::ZERO)];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    fn without_return_after_and_maxwait_the_node_never_waits_and_a_later_result_is_late() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            let (release_sender, external_task) = spawn_until_released(&node);
            let external_task = external_task.maxwait(Time::ZERO);
            let ended_at = node.wait(1 * MS).await;
            task_log.borrow_mut().push(("timer", ended_at));
            release_sender.send(()).unwrap();
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        let expected = [("timer", 1 * MS), ("result", (1 * MS).next_microstep())];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    fn a_physical_result_gets_the_wall_clock_at_its_arrival_and_the_node_never_waits_for_it() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let (task_log, task_scheduler) = (log.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let (release_sender, external_task) = spawn_until_released(&node);
            let external_task = external_task.physical();
            // The node promises its receivers nothing about the result.
            assert_eq!(task_scheduler.ent(), Time::FOREVER);
            let ended_at = node.wait(1 * S).await;
            task_log.borrow_mut().push(("timer", ended_at));
            release_sender.send(()).unwrap();
            assert_eq!(external_task.await, 7);
            assert!(task_scheduler.is_physical.get());
            task_log.borrow_mut().push(("result", node.now()));
        });
        let log = log.borrow();
        assert_eq!(log[0], ("timer", 1 * S));
        assert!(log[1].1 >= HOUR, "{} is not from the wall clock", log[1].1);
    }

    #[test]
    #[should_panic(expected = "a physical spawn takes no return_after and no maxwait")]
    fn a_physical_spawn_with_a_return_after_panics() {
        let (node, _) = node_and_log(&NodeScheduler::fast_forward());
        drop(node.spawn(async {}).return_after(Time::ZERO).physical());
    }

    #[test]
    #[should_panic(expected = "a physical spawn takes no return_after and no maxwait")]
    fn a_physical_spawn_with_a_maxwait_panics() {
        let (node, _) = node_and_log(&NodeScheduler::fast_forward());
        drop(node.spawn(async {}).physical().maxwait(Time::ZERO));
    }

    #[test]
    #[should_panic(expected = "return_after needs a Time of zero or more")]
    fn a_negative_return_after_panics() {
        let (node, _) = node_and_log(&NodeScheduler::fast_forward());
        drop(node.spawn(async {}).return_after(Time::ZERO - 1 * MS));
    }

    #[test]
    #[should_panic(expected = "maxwait needs a Time of zero or more")]
    fn a_negative_maxwait_panics() {
        let (node, _) = node_and_log(&NodeScheduler::fast_forward());
        drop(node.spawn(async {}).maxwait(Time::ZERO - 1 * MS));
    }

    #[test]
    #[should_panic(expected = "the options of an `ExternalTask` are given at the call")]
    fn an_option_given_after_the_task_has_awaited_panics() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, _) = node_and_log(&scheduler);
        scheduler.run_user(async move {
            let external_task = node.spawn(async {});
            node.wait(1 * MS).await;
            drop(external_task.maxwait(Time::ZERO));
        });
    }

    #[test]
    fn the_return_after_that_is_given_last_counts() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            let external_task = node.spawn(async {}).return_after(10 * MS);
            external_task.return_after(5 * MS).await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        assert_eq!(*log.borrow(), [("result", 5 * MS)]);
    }

    #[test]
    fn the_result_of_a_call_at_a_wall_clock_timestamp_holds_the_node_at_its_timestamp() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        log_timer(&node, &log, 20 * MS);
        let task_log = log.clone();
        scheduler.run_user(async move {
            node.wait(5 * MS).await;
            node.scheduler.is_physical.set(true);
            node.spawn(slow_work()).return_after(10 * MS).await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        assert_eq!(*log.borrow(), [("result", 15 * MS), ("timer", 20 * MS)]);
    }

    #[test]
    fn a_node_that_has_no_later_event_handles_a_result_on_time_after_its_maxwait_is_over() {
        // The wall clock is long past the timestamp of the result plus its maxwait.
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let (release_sender, external_task) = spawn_until_released(&node);
        let external_task = external_task.return_after(10 * MS).maxwait(Time::ZERO);
        let task_log = log.clone();
        let task = async move {
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        };
        let frame_transfer = async move {
            Timer::after(Duration::from_millis(100)).await;
            release_sender.send(()).unwrap();
        };
        scheduler.run(frame_transfer, vec![Box::pin(task)]);
        assert_eq!(*log.borrow(), [("result", 10 * MS)]);
    }

    #[test]
    fn dropping_the_external_task_ends_the_wait_for_its_result() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        scheduler.run_user(async move {
            let (release_sender, external_task) = spawn_until_released(&node);
            drop(external_task);
            // Without a maxwait, the node would stay at timestamp zero.
            let ended_at = node.wait(1 * MS).await;
            task_log.borrow_mut().push(("timer", ended_at));
            release_sender.send(()).unwrap();
        });
        assert_eq!(*log.borrow(), [("timer", 1 * MS)]);
    }

    #[test]
    fn in_fast_forward_mode_the_node_waits_for_a_result_without_limit_despite_a_maxwait() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, log) = node_and_log(&scheduler);
        log_timer(&node, &log, 1 * MS);
        log_timer(&node, &log, 20 * MS);
        let task_log = log.clone();
        scheduler.run_user(async move {
            node.spawn(slow_work()).maxwait(Time::ZERO).await;
            task_log.borrow_mut().push(("result", node.now()));
            let external_task = node.spawn(slow_work());
            external_task
                .return_after(10 * MS)
                .maxwait(Time::ZERO)
                .await;
            task_log.borrow_mut().push(("result", node.now()));
        });
        let expected = [
            ("result", Time::ZERO),
            ("timer", 1 * MS),
            ("result", 10 * MS),
            ("timer", 20 * MS),
        ];
        assert_eq!(*log.borrow(), expected);
    }

    #[test]
    #[should_panic(expected = "the spawned future failed")]
    fn a_panic_of_the_future_fails_the_node() {
        let scheduler = NodeScheduler::fast_forward();
        let (node, _) = node_and_log(&scheduler);
        scheduler.run_user(async move {
            node.spawn(async { panic!("the spawned future failed") })
                .await
        });
    }

    #[test]
    fn a_node_in_a_shutdown_handles_the_timestamp_of_a_result_only_once_it_has_the_result() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let (release_sender, external_task) = spawn_until_released(&node);
        scheduler.shut_down_at(1 * S);
        let task_log = log.clone();
        let task = async move {
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        };
        // The wall clock is past the shutdown timestamp long before the result arrives.
        let frame_transfer = async move {
            Timer::after(Duration::from_millis(100)).await;
            release_sender.send(()).unwrap();
        };
        scheduler.run(frame_transfer, vec![Box::pin(task)]);
        assert_eq!(*log.borrow(), [("result", Time::ZERO)]);
        assert_eq!(scheduler.now(), 1 * S);
    }

    #[test]
    fn an_interrupted_node_shuts_down_while_it_waits_without_limit_for_a_result() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let task_log = log.clone();
        let (release_sender, release_receiver) = oneshot::channel::<()>();
        let task = async move {
            node.wait(1 * S).await;
            node.spawn(async move { release_receiver.await.unwrap() })
                .await;
            task_log.borrow_mut().push(("result", node.now()));
        };
        let interrupted_scheduler = scheduler.clone();
        let frame_transfer = async move {
            Timer::after(Duration::from_millis(100)).await;
            interrupted_scheduler.shut_down_now();
        };
        scheduler.run(frame_transfer, vec![Box::pin(task)]);
        // The node shut down at a timestamp from the wall clock, without the result.
        assert!(scheduler.now() >= HOUR);
        assert_eq!(*log.borrow(), []);
        release_sender.send(()).unwrap();
    }

    #[test]
    fn a_result_that_arrives_after_the_node_has_shut_down_is_not_handled() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let (release_sender, external_task) = spawn_until_released(&node);
        let external_task = external_task.maxwait(Time::ZERO);
        // The future ends when the node shuts down, so its result arrives after that.
        let release = Box::new(move || release_sender.send(()).unwrap());
        *scheduler.shutdown_function.borrow_mut() = Some(release);
        scheduler.shut_down_at(1 * S);
        let task_log = log.clone();
        let task = async move {
            external_task.await;
            task_log.borrow_mut().push(("result", node.now()));
        };
        // The node's link to the coordinator stays open after the shutdown, as the node does.
        let frame_transfer = Timer::after(Duration::from_millis(100));
        scheduler.run(frame_transfer, vec![Box::pin(task)]);
        assert_eq!(scheduler.now(), 1 * S);
        assert_eq!(*log.borrow(), []);
    }

    #[test]
    fn a_result_that_arrives_after_the_node_was_interrupted_is_not_handled() {
        let scheduler = NodeScheduler::realtime(HOUR);
        let (node, log) = node_and_log(&scheduler);
        let fast_external_task = node.spawn(async { 7 });
        let (release_sender, slow_external_task) = spawn_until_released(&node);
        let task_log = log.clone();
        let task = async move {
            // The node waits for both results, and delivers the fast one when it is interrupted.
            fast_external_task.await;
            task_log.borrow_mut().push(("fast result", node.now()));
            release_sender.send(()).unwrap();
            // The slow result arrives while this task still runs at the timestamp of the call.
            std::thread::sleep(Duration::from_millis(100));
            slow_external_task.await;
            task_log.borrow_mut().push(("slow result", node.now()));
        };
        let interrupted_scheduler = scheduler.clone();
        let frame_transfer = async move {
            Timer::after(Duration::from_millis(100)).await;
            interrupted_scheduler.shut_down_now();
        };
        scheduler.run(frame_transfer, vec![Box::pin(task)]);
        assert_eq!(*log.borrow(), [("fast result", Time::ZERO)]);
    }
}
