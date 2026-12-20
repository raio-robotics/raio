//! The worker threads of a process, which run what its nodes spawn, in parallel with the tasks of
//! the nodes.

use std::collections::VecDeque;
use std::sync::{Condvar, LazyLock, Mutex};
use std::thread;

/// What a node spawns: one worker thread runs it from start to end.
pub(crate) type WorkerTask = Box<dyn FnOnce() + Send>;

struct WorkerThreadsState {
    /// The tasks that no worker thread has taken yet, in the order in which they were spawned.
    pending_task_queue: VecDeque<WorkerTask>,
    thread_count: usize,
    /// The number of worker threads that wait for a task.
    idle_thread_count: usize,
}

/// Runs each task on one of its threads. The threads never end: a thread that has run a task
/// waits for the next one.
pub(crate) struct WorkerThreads {
    state: Mutex<WorkerThreadsState>,
    task_added: Condvar,
}

/// The number of processors of the machine. Asking the system for it takes longer than the
/// rest of a spawn.
static PROCESSOR_COUNT: LazyLock<usize> =
    LazyLock::new(|| thread::available_parallelism().unwrap().get());

/// The worker threads that the nodes of this process share.
pub(crate) static PROCESS_WORKER_THREADS: WorkerThreads = WorkerThreads::new();

impl WorkerThreads {
    const fn new() -> Self {
        Self {
            state: Mutex::new(WorkerThreadsState {
                pending_task_queue: VecDeque::new(),
                thread_count: 0,
                idle_thread_count: 0,
            }),
            task_added: Condvar::new(),
        }
    }

    /// Run a task on a worker thread. A new thread starts only if none is idle, and there is at
    /// most one thread for each processor of the machine: beyond that, the task waits for a
    /// thread that has finished its own.
    pub(crate) fn run(&'static self, task: WorkerTask) {
        let mut state = self.state.lock().unwrap();
        state.pending_task_queue.push_back(task);
        // Each idle thread takes one pending task.
        let is_every_thread_taken = state.pending_task_queue.len() > state.idle_thread_count;
        if is_every_thread_taken && state.thread_count < *PROCESSOR_COUNT {
            state.thread_count += 1;
            let thread = thread::Builder::new().name("raio-worker".to_string());
            thread.spawn(|| self.run_tasks()).unwrap();
        } else {
            self.task_added.notify_one();
        }
    }

    /// Run pending tasks one after another, and wait when there is none.
    fn run_tasks(&self) {
        let mut state = self.state.lock().unwrap();
        loop {
            match state.pending_task_queue.pop_front() {
                Some(task) => {
                    drop(state);
                    task();
                    state = self.state.lock().unwrap();
                }
                None => {
                    state.idle_thread_count += 1;
                    state = self.task_added.wait(state).unwrap();
                    state.idle_thread_count -= 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{Sender, channel};
    use std::time::Duration;

    use super::*;

    /// Worker threads of their own, so that a test counts only the threads that it starts.
    fn worker_threads() -> &'static WorkerThreads {
        Box::leak(Box::new(WorkerThreads::new()))
    }

    /// Run a task that tells when it has started, and ends when the returned sender is dropped.
    fn run_until_released(
        worker_threads: &'static WorkerThreads,
        started_sender: Sender<()>,
    ) -> Sender<()> {
        let (release_sender, release_receiver) = channel::<()>();
        worker_threads.run(Box::new(move || {
            started_sender.send(()).unwrap();
            release_receiver.recv().unwrap_err();
        }));
        release_sender
    }

    fn wait_until_idle(worker_threads: &WorkerThreads, idle_thread_count: usize) {
        while worker_threads.state.lock().unwrap().idle_thread_count != idle_thread_count {
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn thread_count(worker_threads: &WorkerThreads) -> usize {
        worker_threads.state.lock().unwrap().thread_count
    }

    #[test]
    fn a_new_worker_thread_starts_only_if_none_is_idle() {
        let worker_threads = worker_threads();
        let (started_sender, started_receiver) = channel();

        drop(run_until_released(worker_threads, started_sender.clone()));
        started_receiver.recv().unwrap();
        wait_until_idle(worker_threads, 1);
        assert_eq!(thread_count(worker_threads), 1);

        // The idle thread takes the next task.
        let first_release = run_until_released(worker_threads, started_sender.clone());
        started_receiver.recv().unwrap();
        assert_eq!(thread_count(worker_threads), 1);

        // That thread is busy, so a task that comes now gets a new thread.
        let second_release = run_until_released(worker_threads, started_sender);
        started_receiver.recv().unwrap();
        assert_eq!(thread_count(worker_threads), 2);

        drop((first_release, second_release));
        wait_until_idle(worker_threads, 2);
    }

    #[test]
    fn a_process_has_at_most_one_worker_thread_for_each_processor() {
        let worker_threads = worker_threads();
        let processor_count = *PROCESSOR_COUNT;
        let (started_sender, started_receiver) = channel();

        let releases: Vec<_> = (0..processor_count + 2)
            .map(|_| run_until_released(worker_threads, started_sender.clone()))
            .collect();
        for _ in 0..processor_count {
            started_receiver.recv().unwrap();
        }
        assert_eq!(thread_count(worker_threads), processor_count);
        // The two tasks beyond the number of processors wait for a thread.
        let pending_task_count = || {
            worker_threads
                .state
                .lock()
                .unwrap()
                .pending_task_queue
                .len()
        };
        assert_eq!(pending_task_count(), 2);

        drop(releases);
        for _ in 0..2 {
            started_receiver.recv().unwrap();
        }
        wait_until_idle(worker_threads, processor_count);
        assert_eq!(thread_count(worker_threads), processor_count);
    }
}
