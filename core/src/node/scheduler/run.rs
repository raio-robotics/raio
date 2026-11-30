use std::future::Future;

use super::NodeScheduler;
use super::shutdown::Stage;
use crate::runtime::{BoxFuture, TaskId, WakeKind};

impl NodeScheduler {
    /// Run until frame transfer and all user tasks finish, or until the node has shut down.
    pub(crate) fn run(
        &self,
        frame_transfer: impl Future<Output = ()> + 'static,
        tasks: Vec<BoxFuture<()>>,
    ) {
        let root = self.runtime.spawn_internal(frame_transfer);
        for task in tasks {
            self.spawn(task);
        }
        self.run_until(|| {
            // A node in a shutdown runs on until the shutdown timestamp.
            let finished = match self.shutdown.get() {
                Stage::Running => self.user_tasks_finished(),
                stage => stage == Stage::Done,
            };
            self.runtime.finished(root) && finished
        });
        // Dropping what still runs closes the node's link to the coordinator.
        self.runtime.clear();
    }

    /// Process task wakes and advance timestamps until idle and done.
    pub(super) fn run_until(&self, done: impl Fn() -> bool) {
        loop {
            if self.aborted.get() {
                return;
            }
            if let Some((task, kind)) = self.runtime.next_wake() {
                self.handle_wake(task, kind);
                continue;
            }

            // Every runnable task has run. A node whose tasks have all ended finishes here,
            // unless its app is shutting down: then it stays open until the shutdown timestamp.
            if self.user_tasks_finished() && self.shutdown.get() == Stage::Running {
                self.finish();
            }

            // Finish the current timestamp by sending its output and the node's ENT promise.
            self.send_frame(|| self.ent());

            if self.shutdown.get() == Stage::Now {
                // An interrupted node shuts down at a physical timestamp, ahead of all it has
                // queued.
                self.finish_at(self.mint_physical_timestamp(), true);
                continue;
            }

            let next = self.next_safe_timestamp();
            if self.advance_if_due(next) {
                // A node that never waits still has to hear its sockets and its timers.
                self.runtime.poll_io();
                continue;
            }
            if done() {
                return;
            }

            let alarm_due = next.and_then(|timestamp| self.due(timestamp));
            if let Some((task, kind)) = self.runtime.wait_wake_until(alarm_due) {
                self.handle_wake(task, kind);
            }
        }
    }

    /// Apply the wake policy before polling a task.
    fn handle_wake(&self, task: TaskId, kind: WakeKind) {
        if self.runtime.finished(task) {
            return; // Ignore stale wakes from tasks that already finished.
        }
        if self.shutdown.get() == Stage::Done && self.user_tasks.borrow().contains(&task) {
            return; // Nothing but the shutdown function runs at or after the shutdown timestamp.
        }
        match kind {
            WakeKind::Physical => self.defer(task),
            WakeKind::Resume => {
                // Handle the case when a task is waiting on multiple futures. If any of these are physical, make the task physical.
                if self.foreign.release(task) {
                    // This task may observe its foreign result now, so the timestamp is physical.
                    self.physical.set(true);
                }
                self.runtime.poll(task);
            }
        }
    }

    /// Assign a physical resumption timestamp to a task woken by a foreign future.
    pub(in crate::node) fn defer(&self, task: TaskId) {
        self.foreign.defer(task, || {
            (
                self.mint_physical_timestamp(),
                self.runtime.waker_for(task, WakeKind::Resume),
            )
        });
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    use futures::channel::oneshot;
    use futures::future::{Either, select};

    use super::super::testing::{Frames, node_rig};
    use super::*;
    use crate::app::{Builder, InputPort};
    use crate::driver::Timer;
    use crate::node::{ExecutionMode, Node};
    use crate::runtime::Runtime;
    use crate::time::{MS, S, Time};

    /// Record whether a wait preserves the physical flag of its triggering input.
    fn wait_after(physical: bool) -> ((bool, bool), Frames) {
        let (_runtime, scheduler, sink) = node_rig();
        let (port, channel) = InputPort::local(&scheduler);
        let node = Node {
            scheduler: scheduler.clone(),
        };
        if physical {
            channel.push_physical(2 * MS, 7);
        } else {
            channel.push(2 * MS, 7);
        }
        channel.update_remote_ent(Time::FOREVER);

        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            port.wait().await;
            let armed_at = task_scheduler.is_physical();
            node.wait(1 * MS).await;
            out.set(Some((armed_at, task_scheduler.is_physical())));
        });
        (seen.get().unwrap(), sink.sent.borrow().clone())
    }

    #[test]
    fn a_wait_armed_at_a_physical_timestamp_elapses_physically() {
        let (flags, frames) = wait_after(true);
        assert_eq!(flags, (true, true));
        // Both frames are physical and promise no further logical events.
        assert_eq!(
            frames,
            vec![(2 * MS, Time::FOREVER, true), (3 * MS, Time::FOREVER, true)]
        );
    }

    #[test]
    fn a_wait_armed_at_a_logical_timestamp_stays_logical() {
        let (flags, frames) = wait_after(false);
        assert_eq!(flags, (false, false));
        assert_eq!(
            frames,
            vec![(2 * MS, 3 * MS, false), (3 * MS, Time::FOREVER, false)]
        );
    }

    fn send_later(value: i64) -> (oneshot::Receiver<i64>, std::thread::JoinHandle<()>) {
        let (done, result) = oneshot::channel();
        let worker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            done.send(value).unwrap();
        });
        (result, worker)
    }

    #[test]
    fn a_foreign_future_resumes_at_a_fresh_physical_timestamp() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let (result, worker) = send_later(7);

        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            // Begin at a logical timestamp before awaiting the foreign result.
            let started = node.wait(1 * MS).await;
            // The foreign future uses the task's default Physical waker.
            let value = result.await.unwrap();
            out.set(Some((
                started,
                value,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
        });
        worker.join().unwrap();

        let (started, value, resumed, physical) = seen.get().unwrap();
        assert_eq!((started, value, physical), (1 * MS, 7, true));
        assert!(resumed > started);
        // A foreign result creates a physical timestamp without lowering the logical ENT.
        assert_eq!(
            *sink.sent.borrow(),
            vec![
                (1 * MS, Time::FOREVER, false),
                (resumed, Time::FOREVER, true)
            ]
        );
    }

    #[test]
    fn a_pending_foreign_future_does_not_hold_time() {
        let (_runtime, scheduler, sink) = node_rig();
        let ticker = Node {
            scheduler: scheduler.clone(),
        };
        let (done, result) = oneshot::channel::<i64>();

        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.spawn(async move {
            let value = result.await.unwrap();
            out.set(Some((
                task_scheduler.now(),
                task_scheduler.is_physical(),
                value,
            )));
        });
        scheduler.run_user(async move {
            // Other tasks can advance logical time while this result is pending.
            ticker.wait(1 * MS).await;
            ticker.wait(1 * MS).await;
            done.send(7).unwrap(); // The waiting task still treats this completion as physical.
        });

        let (resumed, physical, value) = seen.get().unwrap();
        assert!(resumed > 2 * MS, "{resumed}");
        assert_eq!((physical, value), (true, 7));
        assert_eq!(
            *sink.sent.borrow(),
            vec![
                (1 * MS, 2 * MS, false),
                (2 * MS, Time::FOREVER, false),
                (resumed, Time::FOREVER, true)
            ]
        );
    }

    #[test]
    fn a_logical_event_reaching_a_deferred_task_makes_its_timestamp_physical() {
        let (runtime, scheduler, sink) = node_rig();
        let (port, channel) = InputPort::local(&scheduler);
        let (result, worker) = send_later(7);
        // The later-arriving input has an earlier timestamp than the deferred foreign resumption.
        // Its thread waits for the worker, so the input arrives after the foreign result
        // however late the worker runs.
        let (after, then) = oneshot::channel::<()>();
        let later = std::thread::spawn(move || {
            worker.join().unwrap();
            std::thread::sleep(Duration::from_millis(15));
            after.send(()).unwrap();
        });
        runtime.spawn_internal(async move {
            then.await.unwrap();
            channel.push(1 * MS, 5);
            channel.update_remote_ent(Time::FOREVER);
        });

        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let arrived = match select(port.wait(), result).await {
                Either::Left((value, _)) => *value.unwrap().0,
                Either::Right(_) => unreachable!("the value is delivered first"),
            };
            out.set(Some((
                arrived,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
        });
        later.join().unwrap();

        // The task can observe its foreign result at the input's timestamp.
        assert_eq!(seen.get(), Some((5, 1 * MS, true)));
        // The input wake cancels the task's separate physical resumption timestamp.
        assert_eq!(*sink.sent.borrow(), vec![(1 * MS, Time::FOREVER, true)]);
        assert_eq!(scheduler.now(), 1 * MS);
    }

    /// Yield once by requesting another poll.
    async fn yield_once() {
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await
    }

    #[test]
    fn the_node_advances_only_once_no_task_can_run() {
        let (runtime, scheduler, _sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let timestamps = Rc::new(RefCell::new(Vec::new()));
        for _ in 0..2 {
            let (timestamps, scheduler) = (timestamps.clone(), scheduler.clone());
            runtime.spawn_internal(async move {
                timestamps.borrow_mut().push(scheduler.now());
                yield_once().await; // A queued wake keeps the current timestamp open.
                timestamps.borrow_mut().push(scheduler.now());
            });
        }
        let woke_at = Rc::new(Cell::new(None));
        let out = woke_at.clone();
        scheduler.run_user(async move { out.set(Some(node.wait(1 * MS).await)) });
        // Every runnable task finished before logical time advanced.
        assert_eq!(*timestamps.borrow(), vec![Time::ZERO; 4]);
        assert_eq!(woke_at.get(), Some(1 * MS));
    }

    #[test]
    fn tasks_woken_at_one_timestamp_run_in_the_order_they_were_spawned() {
        let (_runtime, scheduler, _sink) = node_rig();
        let (first, first_channel) = InputPort::local(&scheduler);
        let (second, second_channel) = InputPort::local(&scheduler);
        for channel in [&first_channel, &second_channel] {
            channel.push(1 * MS, 0);
            channel.update_remote_ent(Time::FOREVER);
        }
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let order = Rc::new(RefCell::new(Vec::new()));

        // The node wakes the task of its alarm first, then the tasks of its inputs as created.
        let out = order.clone();
        scheduler.spawn(async move {
            second.wait().await;
            out.borrow_mut().push("second input");
        });
        let out = order.clone();
        scheduler.spawn(async move {
            first.wait().await;
            out.borrow_mut().push("first input");
        });
        let out = order.clone();
        scheduler.run_user(async move {
            node.wait(1 * MS).await;
            out.borrow_mut().push("alarm");
        });
        assert_eq!(*order.borrow(), ["second input", "first input", "alarm"]);
    }

    #[test]
    fn every_due_timestamp_is_completed_before_the_node_waits() {
        let (_runtime, scheduler, sink) = node_rig();
        let (_port, channel) = InputPort::local(&scheduler);
        channel.push(1 * S, 1); // Delivery must advance time even when no task is waiting.
        channel.push(2 * S, 2);
        channel.update_remote_ent(Time::FOREVER);
        let (result, worker) = send_later(7);
        scheduler.run_user(async move {
            result.await.unwrap();
        });
        worker.join().unwrap();

        // Both queued timestamps finish before the foreign result arrives.
        let frames = sink.sent.borrow();
        assert_eq!(
            frames[..2],
            [(1 * S, 2 * S, false), (2 * S, Time::FOREVER, false)]
        );
        // The foreign result resumes after both queued timestamps.
        assert!(frames[2].0 > 2 * S, "{}", frames[2].0);
    }

    #[test]
    fn a_node_that_never_waits_still_fires_its_timers() {
        let (runtime, scheduler, _sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let stop = scheduler.clone();
        runtime.spawn_internal(async move {
            Timer::after(Duration::from_millis(20)).await;
            stop.shut_down_now();
        });
        let start = Instant::now();
        scheduler.run_user(async move {
            // In fast-forward mode the next timestamp is always due, so the node never waits.
            while start.elapsed() < Duration::from_secs(10) {
                node.wait(1 * MS).await;
            }
        });
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "the timer never fired"
        );
    }

    #[test]
    fn a_foreign_wake_of_an_internal_task_runs_at_once() {
        let (runtime, scheduler, _sink) = node_rig();
        let (result, worker) = send_later(7);
        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        let (done, finished) = oneshot::channel();
        runtime.spawn_internal(async move {
            let value = result.await.unwrap();
            out.set(Some((
                value,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
            done.send(()).unwrap();
        });
        scheduler.run(async move { finished.await.unwrap() }, Vec::new());
        worker.join().unwrap();
        // Internal tasks resume without creating a new timestamp.
        assert_eq!(seen.get(), Some((7, Time::ZERO, false)));
    }

    #[test]
    fn a_resume_waker_woken_from_a_thread_is_not_deferred() {
        let (_runtime, scheduler, _sink) = node_rig();
        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let mut handed_out = false;
            std::future::poll_fn(|cx| {
                if handed_out {
                    return Poll::Ready(());
                }
                handed_out = true;
                let resume = Runtime::waker(cx, WakeKind::Resume);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(5));
                    resume.wake();
                });
                Poll::Pending
            })
            .await;
            out.set(Some((task_scheduler.now(), task_scheduler.is_physical())));
        });
        // Resume wakes poll at the current timestamp without physical deferral.
        assert_eq!(seen.get(), Some((Time::ZERO, false)));
    }

    #[test]
    fn builder_execution_mode_controls_wait_pacing() {
        let runtime = Rc::new(Runtime::new());
        let scheduler = Rc::new(NodeScheduler::new(runtime));
        let mut builder = Builder::new(0, scheduler.clone());
        let node = builder.node();
        let seen = Rc::new(Cell::new(None));
        let out = seen.clone();
        let target = 3600 * S;
        scheduler.spawn(async move {
            out.set(Some(node.wait(target).await));
        });

        scheduler.run_until_idle();
        assert_eq!(seen.get(), None); // Realtime mode waits for the wall clock.
        assert_eq!(scheduler.now(), Time::ZERO);

        builder.execution_mode(ExecutionMode::FastForward);
        scheduler.run_until_idle();
        assert_eq!(seen.get(), Some(target)); // FastForward mode removes the wall-clock wait.
        assert_eq!(scheduler.now(), target);
    }

    #[test]
    fn a_realtime_node_sleeps_until_the_timestamp() {
        let (_runtime, scheduler, _sink) = node_rig();
        scheduler.execution_mode.set(ExecutionMode::Realtime);
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let start = Instant::now();
        scheduler.run_user(async move {
            node.wait(5 * MS).await;
        });
        assert!(start.elapsed() >= Duration::from_millis(5));
    }

    #[test]
    fn an_unrelated_advance_does_not_absorb_a_deferred_task() {
        let (runtime, scheduler, _sink) = node_rig();
        let (a, a_channel) = InputPort::local(&scheduler);
        let (_b, b_channel) = InputPort::local(&scheduler);
        // This input has no logical events but remains open.
        a_channel.update_remote_ent(Time::FOREVER);
        // The result arrives after 5ms and gets a physical resumption timestamp.
        let (result, worker) = send_later(7);
        // B arrives later in wall-clock time but has an earlier logical timestamp.
        let (after, then) = oneshot::channel::<()>();
        let later = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            after.send(()).unwrap();
        });
        runtime.spawn_internal(async move {
            then.await.unwrap();
            b_channel.push(3 * MS, 1);
            b_channel.update_remote_ent(Time::FOREVER);
        });

        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let value = match select(a.wait(), result).await {
                Either::Left(_) => unreachable!("A never delivers"),
                Either::Right((value, _)) => value.unwrap(),
            };
            out.set(Some((
                value,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
        });
        worker.join().unwrap();
        later.join().unwrap();

        let (value, resumed_at, physical) = seen.get().unwrap();
        assert_eq!((value, physical), (7, true));
        assert!(
            resumed_at > 3 * MS,
            "resumed at {resumed_at}: B's timestamp, where nothing of A's arrived"
        );
    }

    #[test]
    fn an_external_future_runs_on_a_worker_thread_and_gives_its_output_physically() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let spawn_timestamp = node.wait(1 * MS).await;
            let external_task = node.spawn(async {
                std::thread::sleep(Duration::from_millis(5));
                std::thread::current().id()
            });
            let worker_thread_id = external_task.await;
            out.set(Some((
                spawn_timestamp,
                worker_thread_id,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
        });
        let (spawn_timestamp, worker_thread_id, output_timestamp, is_physical) =
            seen.get().unwrap();
        assert_ne!(worker_thread_id, std::thread::current().id());
        assert_eq!((spawn_timestamp, is_physical), (1 * MS, true));
        assert!(output_timestamp > spawn_timestamp);
        // An unfinished external future does not lower the logical ENT.
        assert_eq!(
            *sink.sent.borrow(),
            vec![
                (1 * MS, Time::FOREVER, false),
                (output_timestamp, Time::FOREVER, true)
            ]
        );
    }

    #[test]
    fn an_external_output_that_came_before_its_task_awaited_it_is_taken_physically() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let seen = Rc::new(Cell::new(None));
        let (out, task_scheduler) = (seen.clone(), scheduler.clone());
        scheduler.run_user(async move {
            let (return_sender, return_receiver) = std::sync::mpsc::channel();
            let external_task = node.spawn(async move {
                return_sender.send(()).unwrap();
                7
            });
            // The worker thread sends the output right after the future returns.
            return_receiver.recv().unwrap();
            std::thread::sleep(Duration::from_millis(5));
            node.wait(1 * MS).await;
            let output = external_task.await;
            out.set(Some((
                output,
                task_scheduler.now(),
                task_scheduler.is_physical(),
            )));
        });
        let (output, output_timestamp, is_physical) = seen.get().unwrap();
        assert_eq!((output, is_physical), (7, true));
        assert!(output_timestamp > 1 * MS, "{output_timestamp}");
        assert_eq!(
            *sink.sent.borrow(),
            vec![
                (1 * MS, Time::FOREVER, false),
                (output_timestamp, Time::FOREVER, true)
            ]
        );
    }

    #[test]
    #[should_panic(expected = "broken")]
    fn a_panic_of_an_external_future_fails_the_node() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        scheduler.run_user(async move { node.spawn(async { panic!("broken") }).await });
    }

    #[test]
    #[should_panic(expected = "broken")]
    fn a_panic_of_an_external_future_that_no_task_awaits_fails_the_node() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        scheduler.run_user(async move {
            drop(node.spawn(async { panic!("broken") }));
            // The node keeps running for long enough to receive the panic.
            node.spawn(async { std::thread::sleep(Duration::from_millis(50)) })
                .await;
        });
    }

    #[test]
    fn an_external_future_keeps_running_when_its_external_task_is_dropped() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node { scheduler };
        let (run_sender, run_receiver) = std::sync::mpsc::channel();
        drop(node.spawn(async move { run_sender.send(()).unwrap() }));
        run_receiver.recv().unwrap();
    }

    #[test]
    fn a_scheduled_output_is_given_at_its_timestamp_however_long_its_future_takes() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Rc::new(Node {
            scheduler: scheduler.clone(),
        });
        let seen = Rc::new(RefCell::new(Vec::new()));
        let (release_sender, release_receiver) = std::sync::mpsc::channel();
        let (out, ticking_node) = (seen.clone(), node.clone());
        scheduler.spawn(async move {
            for _ in 0..3 {
                let tick_timestamp = ticking_node.wait(4 * MS).await;
                out.borrow_mut().push(("tick", tick_timestamp, false));
                if tick_timestamp == 8 * MS {
                    release_sender.send(()).unwrap();
                }
            }
        });
        let out = seen.clone();
        scheduler.run_user(async move {
            node.wait(1 * MS).await;
            // The future returns only after the tick at 8ms, which the node runs meanwhile.
            let external_task = node.spawn_logical(
                async move {
                    release_receiver.recv().unwrap();
                    std::thread::sleep(Duration::from_millis(5));
                    7
                },
                9 * MS,
            );
            assert_eq!(external_task.await, 7);
            out.borrow_mut()
                .push(("output", node.now(), node.is_physical()));
        });
        assert_eq!(
            *seen.borrow(),
            vec![
                ("tick", 4 * MS, false),
                ("tick", 8 * MS, false),
                ("output", 10 * MS, false),
                ("tick", 12 * MS, false),
            ]
        );
        // The node promises the output's timestamp until it reaches it.
        assert_eq!(
            *sink.sent.borrow(),
            vec![
                (1 * MS, 4 * MS, false),
                (4 * MS, 8 * MS, false),
                (8 * MS, 10 * MS, false),
                (10 * MS, 12 * MS, false),
                (12 * MS, Time::FOREVER, false),
            ]
        );
    }

    #[test]
    fn a_scheduled_output_awaited_after_its_timestamp_is_given_at_once() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let seen = Rc::new(Cell::new(None));
        let out = seen.clone();
        scheduler.run_user(async move {
            let external_task = node.spawn_logical(async { 7 }, 2 * MS);
            node.wait(5 * MS).await;
            out.set(Some((external_task.await, node.now(), node.is_physical())));
        });
        assert_eq!(seen.get(), Some((7, 5 * MS, false)));
        // The output's timestamp is an event of the node, though no task runs at it.
        assert_eq!(
            *sink.sent.borrow(),
            vec![(2 * MS, 5 * MS, false), (5 * MS, Time::FOREVER, false)]
        );
    }

    #[test]
    fn a_scheduled_output_of_a_future_spawned_at_a_physical_timestamp_is_physical() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node { scheduler };
        let seen = Rc::new(Cell::new(None));
        let out = seen.clone();
        node.scheduler.clone().run_user(async move {
            node.spawn(async {}).await;
            let spawn_timestamp = node.now();
            node.spawn_logical(async {}, 1 * MS).await;
            out.set(Some((node.now() - spawn_timestamp, node.is_physical())));
        });
        assert_eq!(seen.get(), Some((1 * MS, true)));
    }

    #[test]
    fn a_dropped_external_task_does_not_keep_the_node_before_its_scheduled_timestamp() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node { scheduler };
        let seen = Rc::new(Cell::new(None));
        let out = seen.clone();
        // The future does not finish, because the test keeps the sender and sends nothing.
        let (_kept_sender, unfinished_future) = oneshot::channel::<()>();
        node.scheduler.clone().run_user(async move {
            drop(node.spawn_logical(unfinished_future, 1 * MS));
            out.set(Some(node.wait(5 * MS).await));
        });
        assert_eq!(seen.get(), Some(5 * MS));
    }

    #[test]
    #[should_panic(expected = "an external future is pending and nothing can wake it")]
    fn an_external_future_that_nothing_can_wake_fails_the_node() {
        let (_runtime, scheduler, _sink) = node_rig();
        let node = Node { scheduler };
        node.scheduler
            .clone()
            .run_user(async move { node.spawn(std::future::pending::<()>()).await });
    }

    #[test]
    fn a_shutdown_after_the_timestamp_of_a_scheduled_output_waits_for_the_output() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        scheduler.shut_down_at(5 * MS);
        let seen = Rc::new(Cell::new(None));
        let out = seen.clone();
        // The second future does not finish, because the test keeps the sender and sends nothing.
        let (_kept_sender, unfinished_future) = oneshot::channel::<()>();
        scheduler.run_user(async move {
            let external_task = node.spawn_logical(
                async {
                    std::thread::sleep(Duration::from_millis(5));
                    7
                },
                2 * MS,
            );
            out.set(Some((external_task.await, node.now())));
            // The output of this future is for a timestamp after the shutdown, so no task gets it.
            let _ = node.spawn_logical(unfinished_future, 9 * MS).await;
            unreachable!("a task ran after the shutdown timestamp");
        });
        assert_eq!(seen.get(), Some((7, 2 * MS)));
        assert_eq!(
            *sink.sent.borrow(),
            vec![(2 * MS, 11 * MS, false), (5 * MS, Time::FOREVER, false)]
        );
    }

    #[test]
    #[should_panic(expected = "spawn_logical needs a positive delay")]
    fn spawn_logical_refuses_a_delay_of_zero() {
        let (_runtime, scheduler, _sink) = node_rig();
        Node { scheduler }.spawn_logical(async {}, Time::ZERO);
    }

    #[test]
    fn a_task_spawned_by_a_task_keeps_the_node_running() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Rc::new(Node {
            scheduler: scheduler.clone(),
        });
        let seen = Rc::new(Cell::new(None));
        let (out, parent) = (seen.clone(), node.clone());
        scheduler.run_user(async move {
            let child = parent.clone();
            parent.spawn_internal(async move { out.set(Some(child.wait(2 * MS).await)) });
            parent.wait(1 * MS).await;
        });
        assert_eq!(seen.get(), Some(2 * MS));
        // The outputs stay open until the spawned task finishes.
        assert_eq!(
            *sink.sent.borrow(),
            vec![(1 * MS, 2 * MS, false), (2 * MS, Time::FOREVER, false)]
        );
        assert!(sink.closed.get());
    }

    #[test]
    fn an_aborted_node_stops_without_completing_its_timestamp() {
        let (_runtime, scheduler, sink) = node_rig();
        let node = Node {
            scheduler: scheduler.clone(),
        };
        let late = Rc::new(Cell::new(false));
        let (out, other) = (late.clone(), scheduler.clone());
        scheduler.spawn(async move {
            Node { scheduler: other }.wait(5 * MS).await;
            out.set(true);
        });
        scheduler.run_user(async move {
            node.wait(1 * MS).await;
            assert!(!node.timestamp_complete());
            node.abort();
        });
        assert_eq!(scheduler.now(), 1 * MS);
        assert!(!late.get()); // The other task never ran again.
        assert!(sink.sent.borrow().is_empty());
        assert!(!sink.closed.get());
    }
}
