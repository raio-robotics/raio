//! The tasks of a node: each runs one Python coroutine, on the node's runtime or on a worker
//! thread.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use raio::runtime::{Runtime, TaskId, WakeKind};
use raio::time::Time;

use crate::awaitable::{Awaitable, Outcome, PyFuture, to_future};
use crate::node::{RunningNode, running};
use crate::ports::Closed;
use crate::time::PyTime;

/// How the coroutine of a task ended, for the tasks that await it.
#[derive(Default)]
pub(crate) struct TaskEnding {
    outcome: RefCell<Option<Outcome>>,
    /// True once a task has received the outcome.
    is_awaited: Cell<bool>,
    /// Wake the tasks that await the outcome.
    awaiting_task_wakers: RefCell<BTreeMap<TaskId, Waker>>,
}

impl TaskEnding {
    /// Take the error of the coroutine, if no task has received it.
    pub(crate) fn take_unawaited_error(&self) -> Option<PyErr> {
        if self.is_awaited.get() {
            return None;
        }
        self.outcome.take()?.err()
    }
}

impl Drop for TaskEnding {
    /// An error that no task can await anymore fails the node.
    fn drop(&mut self) {
        // After the node has ended there is none to fail: `run_node` took the unawaited errors.
        if let Some(error) = self.take_unawaited_error()
            && let Ok(running) = running()
        {
            running.fail(error);
        }
    }
}

/// A coroutine that a task started, on the node's thread or on a worker thread.
#[pyclass(unsendable, module = "raio")]
#[derive(Default)]
pub(crate) struct Task {
    ending: Rc<TaskEnding>,
}

#[pymethods]
impl Task {
    /// True if the task has finished.
    fn done(&self) -> bool {
        self.ending.outcome.borrow().is_some()
    }

    /// Wait for the task, then return its result or raise its error.
    fn __await__(&self) -> Awaitable {
        let ending = self.ending.clone();
        Awaitable::new(poll_fn(move |cx| {
            if let Some(outcome) = &*ending.outcome.borrow() {
                ending.is_awaited.set(true);
                return Poll::Ready(Python::attach(|py| match outcome {
                    Ok(result) => Ok(result.clone_ref(py)),
                    Err(error) => Err(error.clone_ref(py)),
                }));
            }
            let waker = Runtime::waker(cx, WakeKind::Resume);
            ending
                .awaiting_task_wakers
                .borrow_mut()
                .insert(Runtime::current_task(cx), waker);
            Poll::Pending
        }))
    }
}

/// Run a future as a task of the node. Its error is raised in the tasks that await the returned
/// `Task`, and fails the node if none does.
pub(crate) fn spawn_task(running: &Rc<RunningNode>, future: PyFuture) -> Task {
    let task = Task::default();
    let (running_node, ending) = (running.clone(), task.ending.clone());
    running.node.spawn_internal(async move {
        let outcome = future.await;
        let outcome = Python::attach(|py| match outcome {
            // A closed port ends a task quietly.
            Err(error) if error.is_instance_of::<Closed>(py) => Ok(py.None()),
            outcome => outcome,
        });
        if outcome.is_err() {
            // `run_node` checks at the node's end whether a task has awaited this error.
            let mut failed_tasks = running_node.failed_tasks.borrow_mut();
            failed_tasks.retain(|ending| ending.strong_count() > 0);
            failed_tasks.push(Rc::downgrade(&ending));
        }
        *ending.outcome.borrow_mut() = Some(outcome);
        for (_, waker) in ending.awaiting_task_wakers.take() {
            waker.wake();
        }
    });
    task
}

/// Start a coroutine on a worker thread, where an asyncio event loop runs it in parallel with the
/// node's tasks. The returned `Task` finishes with the coroutine's result at a physical timestamp,
/// or at the logical timestamp `logical` after the current one.
#[pyfunction]
#[pyo3(signature = (coroutine, *, logical=None))]
fn spawn(coroutine: Py<PyAny>, logical: Option<&PyTime>) -> PyResult<Task> {
    let running = running()?;
    let asyncio_run = async move {
        Python::attach(|py| {
            let result = py.import("asyncio")?.call_method1("run", (coroutine,))?;
            Ok(result.unbind())
        })
    };
    let external_task = match logical {
        Some(delay) if delay.0 <= Time::ZERO => {
            return Err(PyValueError::new_err(
                "spawn needs a positive Time for logical, such as 20 * MS",
            ));
        }
        Some(delay) => running.node.spawn_logical(asyncio_run, delay.0),
        None => running.node.spawn(asyncio_run),
    };
    Ok(spawn_task(&running, Box::pin(external_task)))
}

/// Start a coroutine as another task on the node's thread.
#[pyfunction]
fn spawn_internal(coroutine: &Bound<'_, PyAny>) -> PyResult<Task> {
    Ok(spawn_task(&running()?, to_future(coroutine)?))
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Task>()?;
    module.add_function(wrap_pyfunction!(spawn, module)?)?;
    module.add_function(wrap_pyfunction!(spawn_internal, module)?)?;
    Ok(())
}
