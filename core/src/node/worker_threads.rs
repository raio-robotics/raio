//! The worker threads of a process, which run the external futures of its node.
//!
//! A thread polls one future at a time. A future that waits occupies no thread: it is queued
//! again when it is woken, and any thread polls it next.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::task::Context;
use std::thread;

use futures::task::{ArcWake, waker_ref};

/// At most one thread for each processor.
pub(super) static WORKER_THREADS: LazyLock<WorkerThreads> = LazyLock::new(|| {
    let processor_count = thread::available_parallelism().expect("the processor count is unknown");
    WorkerThreads::new(processor_count.get())
});

/// A future that the worker threads poll.
struct WorkerTask {
    /// `None` once the future has finished. A thread holds the lock while it polls the future, so
    /// a task that is woken during a poll is polled again only after that poll.
    future: Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>,
    worker_threads: &'static WorkerThreads,
}

impl ArcWake for WorkerTask {
    fn wake_by_ref(task: &Arc<Self>) {
        task.worker_threads.enqueue(task.clone());
    }
}

pub(super) struct WorkerThreads {
    max_worker_thread_count: usize,
    state: Mutex<WorkerThreadsState>,
    /// Notifies one idle thread of a task in the queue.
    task_queued: Condvar,
}

#[derive(Default)]
struct WorkerThreadsState {
    /// The tasks that no thread has taken yet for their next poll.
    pending_task_queue: VecDeque<Arc<WorkerTask>>,
    /// The number of threads started. A thread runs until the process ends.
    worker_thread_count: usize,
    /// The number of threads that wait for a task.
    idle_thread_count: usize,
}

impl WorkerThreads {
    fn new(max_worker_thread_count: usize) -> Self {
        Self {
            max_worker_thread_count,
            state: Mutex::default(),
            task_queued: Condvar::new(),
        }
    }

    /// Run `future` on the worker threads. `future` must not panic: a panic ends the thread that
    /// polls it.
    pub(super) fn spawn(&'static self, future: impl Future<Output = ()> + Send + 'static) {
        self.enqueue(Arc::new(WorkerTask {
            future: Mutex::new(Some(Box::pin(future))),
            worker_threads: self,
        }));
    }

    /// Queue a task for its next poll. An idle thread takes it. If no thread is idle, a new thread
    /// starts for it, unless `max_worker_thread_count` threads exist: the task then waits for a
    /// thread to finish its current poll.
    fn enqueue(&'static self, task: Arc<WorkerTask>) {
        let mut state = self.state.lock().unwrap();
        state.pending_task_queue.push_back(task);
        // Each idle thread takes one task, so more tasks than idle threads leaves this one without
        // a thread.
        if state.pending_task_queue.len() <= state.idle_thread_count {
            self.task_queued.notify_one();
        } else if state.worker_thread_count < self.max_worker_thread_count {
            state.worker_thread_count += 1;
            thread::Builder::new()
                .name(format!("raio-worker-{}", state.worker_thread_count))
                .spawn(|| self.poll_tasks())
                .expect("a worker thread failed to start");
        }
    }

    /// Poll the queued tasks one after the other, and wait while the queue is empty.
    fn poll_tasks(&self) -> ! {
        loop {
            let mut state = self.state.lock().unwrap();
            state.idle_thread_count += 1;
            state = self
                .task_queued
                .wait_while(state, |state| state.pending_task_queue.is_empty())
                .unwrap();
            state.idle_thread_count -= 1;
            let task = state.pending_task_queue.pop_front().unwrap();
            drop(state);

            let mut future = task.future.lock().unwrap();
            let waker = waker_ref(&task);
            // A task that was woken twice is queued twice, and may have finished at the first.
            if let Some(unfinished_future) = future.as_mut()
                && unfinished_future
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
            {
                *future = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use futures::channel::oneshot;

    use super::*;

    fn new_worker_threads(max_worker_thread_count: usize) -> &'static WorkerThreads {
        Box::leak(Box::new(WorkerThreads::new(max_worker_thread_count)))
    }

    #[test]
    fn an_idle_thread_takes_the_next_future_and_no_thread_starts() {
        let worker_threads = new_worker_threads(4);
        let (value_sender, value_receiver) = mpsc::channel();
        for value in 0..3 {
            let value_sender = value_sender.clone();
            worker_threads.spawn(async move { value_sender.send(value).unwrap() });
            assert_eq!(value_receiver.recv().unwrap(), value);
            // The thread becomes idle shortly after its future has sent the value.
            while worker_threads.state.lock().unwrap().idle_thread_count == 0 {
                thread::yield_now();
            }
        }
        assert_eq!(worker_threads.state.lock().unwrap().worker_thread_count, 1);
    }

    #[test]
    fn a_thread_starts_for_a_future_when_no_thread_is_idle_up_to_the_maximum() {
        let worker_threads = new_worker_threads(2);
        let (start_sender, start_receiver) = mpsc::channel();
        let mut release_senders = Vec::new();
        for future_index in 0..3 {
            let start_sender = start_sender.clone();
            let (release_sender, release_receiver) = mpsc::channel::<()>();
            // Each future blocks its thread until the test releases it.
            worker_threads.spawn(async move {
                start_sender.send(future_index).unwrap();
                release_receiver.recv().unwrap();
            });
            release_senders.push(release_sender);
        }
        let mut started_futures = [
            start_receiver.recv().unwrap(),
            start_receiver.recv().unwrap(),
        ];
        started_futures.sort();
        assert_eq!(started_futures, [0, 1]);
        let state = worker_threads.state.lock().unwrap();
        assert_eq!(state.worker_thread_count, 2);
        assert_eq!(state.pending_task_queue.len(), 1);
        drop(state);

        // The third future runs on the thread that the first one leaves.
        release_senders[0].send(()).unwrap();
        assert_eq!(start_receiver.recv().unwrap(), 2);
        assert_eq!(worker_threads.state.lock().unwrap().worker_thread_count, 2);
        release_senders[1].send(()).unwrap();
        release_senders[2].send(()).unwrap();
    }

    #[test]
    fn a_waiting_future_leaves_its_thread_to_other_futures() {
        let worker_threads = new_worker_threads(1);
        let (wake_sender, wake_receiver) = oneshot::channel::<()>();
        let (label_sender, label_receiver) = mpsc::channel();
        let waiting_label_sender = label_sender.clone();
        worker_threads.spawn(async move {
            wake_receiver.await.unwrap();
            waiting_label_sender.send("woken").unwrap();
        });
        worker_threads.spawn(async move { label_sender.send("ran").unwrap() });
        assert_eq!(label_receiver.recv().unwrap(), "ran");
        wake_sender.send(()).unwrap();
        assert_eq!(label_receiver.recv().unwrap(), "woken");
    }
}
