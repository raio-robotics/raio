//! The tasks of a node: each runs one Python coroutine, on the node's runtime or on a worker
//! thread.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use raio::app::spawn_refusal;
use raio::runtime::{Runtime, TaskId, WakeKind};
use raio::serializer::{Payload, Serializer};
use raio::time::Time;

use crate::awaitable::{Awaitable, Outcome, PyFuture, to_future};
use crate::node::{RunningNode, running};
use crate::ports::Closed;
use crate::serializer::{PickleSerializer, PyValue};
use crate::time::PyTime;

/// The number of coroutines that the nodes of this process spawned on worker threads and whose
/// worker thread has not finished with them.
static UNFINISHED_COROUTINE_COUNT: Mutex<usize> = Mutex::new(0);
/// Tells the thread in `wait_for_worker_coroutines` that a coroutine has finished.
static COROUTINE_FINISHED: Condvar = Condvar::new();

#[derive(Default)]
struct TaskState {
    /// The result of the coroutine or the error that it raised, once it has finished.
    outcome: RefCell<Option<Outcome>>,
    /// The waker of each `Joiner` that waits for the outcome, by its task and its number. One
    /// task may wait with several joiners. The tasks wake in the order they were spawned.
    joiner_wakers: RefCell<BTreeMap<(TaskId, usize), Waker>>,
    /// The number of joiners made so far.
    joiner_count: Cell<usize>,
}

/// A coroutine running as its own task of the node, on the node's thread or on a worker thread.
#[pyclass(unsendable, module = "raio")]
#[derive(Default)]
pub(crate) struct Task {
    state: Rc<TaskState>,
}

#[pymethods]
impl Task {
    /// True if the task has finished.
    fn done(&self) -> bool {
        self.state.outcome.borrow().is_some()
    }

    /// Wait for the task and return its result, or raise the error that it raised.
    fn __await__(&self) -> Awaitable {
        let joiner_number = self.state.joiner_count.get();
        self.state.joiner_count.set(joiner_number + 1);
        Awaitable::new(Joiner {
            task_state: self.state.clone(),
            joiner_number,
            waiting_task: None,
        })
    }
}

/// Waits for the outcome of a task. While it waits, a task awaits that task.
struct Joiner {
    task_state: Rc<TaskState>,
    joiner_number: usize,
    /// The task that waits, once it does.
    waiting_task: Option<TaskId>,
}

impl Future for Joiner {
    type Output = Outcome;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        if let Some(outcome) = &*self.task_state.outcome.borrow() {
            return Poll::Ready(Python::attach(|py| match outcome {
                Ok(result) => Ok(result.clone_ref(py)),
                Err(error) => Err(error.clone_ref(py)),
            }));
        }
        let waiting_task = Runtime::current_task(cx);
        let joiner_waker = Runtime::waker(cx, WakeKind::Resume);
        self.task_state
            .joiner_wakers
            .borrow_mut()
            .insert((waiting_task, self.joiner_number), joiner_waker);
        self.waiting_task = Some(waiting_task);
        Poll::Pending
    }
}

impl Drop for Joiner {
    /// A joiner that gives up the wait no longer awaits the task.
    fn drop(&mut self) {
        if let Some(waiting_task) = self.waiting_task {
            let mut joiner_wakers = self.task_state.joiner_wakers.borrow_mut();
            joiner_wakers.remove(&(waiting_task, self.joiner_number));
        }
    }
}

/// Run a future as a task of the node. An error is raised in the tasks that await the task at
/// that moment. If none does, an error other than `Closed` fails the node.
pub(crate) fn spawn_task(running: &Rc<RunningNode>, future: PyFuture) -> Task {
    let task = Task::default();
    let (node, task_state) = (running.clone(), task.state.clone());
    running.node.spawn_internal(async move {
        let outcome = future.await;
        let outcome = Python::attach(|py| match outcome {
            // A closed port ends a task quietly.
            Err(error) if error.is_instance_of::<Closed>(py) => Ok(py.None()),
            outcome => outcome,
        });
        match outcome {
            Err(error) if task_state.joiner_wakers.borrow().is_empty() => node.fail(error),
            outcome => {
                *task_state.outcome.borrow_mut() = Some(outcome);
                for (_, joiner_waker) in task_state.joiner_wakers.take() {
                    joiner_waker.wake();
                }
            }
        }
    });
    task
}

/// What a spawned coroutine returned, or the error that it raised.
struct SpawnOutcome(Outcome);

impl Payload for SpawnOutcome {
    fn default_serializer() -> Rc<dyn Serializer<Self>> {
        Rc::new(SpawnOutcomeSerializer)
    }
}

/// Pickles an outcome as a pair: whether the coroutine returned, and its result or its error.
/// An error keeps its type and its arguments, and loses its traceback.
struct SpawnOutcomeSerializer;

const OUTCOME_PICKLE: PickleSerializer = PickleSerializer {
    value_kind: "the result of a spawned coroutine",
};

impl Serializer<SpawnOutcome> for SpawnOutcomeSerializer {
    fn name(&self) -> &str {
        "pickle"
    }

    fn serialize(&self, outcome: &SpawnOutcome) -> Vec<u8> {
        Python::attach(|py| {
            let pair = match &outcome.0 {
                Ok(result) => (true, result.clone_ref(py)),
                Err(error) => (false, error.value(py).clone().unbind().into_any()),
            };
            let pair = pair.into_pyobject(py).unwrap();
            OUTCOME_PICKLE.serialize(&PyValue(pair.into_any().unbind()))
        })
    }

    fn deserialize(&self, bytes: &[u8]) -> SpawnOutcome {
        Python::attach(|py| {
            let pair = OUTCOME_PICKLE.deserialize(bytes).0;
            let (has_returned, value): (bool, Bound<'_, PyAny>) = pair.extract(py).unwrap();
            SpawnOutcome(match has_returned {
                true => Ok(value.unbind()),
                false => Err(PyErr::from_value(value)),
            })
        })
    }
}

/// A coroutine that `spawn` gave to a worker thread, until the thread has finished with it.
struct WorkerCoroutine(Option<Py<PyAny>>);

impl Drop for WorkerCoroutine {
    fn drop(&mut self) {
        // A coroutine that did not run, because a plugin supplies its result, is closed:
        // Python warns of a coroutine that was never awaited and not closed.
        if let Some(coroutine) = self.0.take() {
            let closed = Python::attach(|py| coroutine.call_method0(py, "close"));
            closed.expect("a coroutine that has not started closes without an error");
        }
        *UNFINISHED_COROUTINE_COUNT.lock().unwrap() -= 1;
        COROUTINE_FINISHED.notify_all();
    }
}

/// Run a coroutine on a worker thread, in an asyncio event loop of its own, in parallel with the
/// tasks of this node.
///
/// The result is for the timestamp of the call plus `return_after`. The node handles that
/// timestamp, or a later one, only once it has the result or the wall clock has reached the
/// timestamp plus `maxwait`; without a maxwait it waits without limit. With `physical`, the
/// result gets the node's wall clock at its arrival as its timestamp, and the node never waits
/// for it.
#[pyfunction]
#[pyo3(signature = (coroutine, *, return_after=None, maxwait=None, physical=false))]
fn spawn(
    coroutine: &Bound<'_, PyAny>,
    return_after: Option<&PyTime>,
    maxwait: Option<&PyTime>,
    physical: bool,
) -> PyResult<Task> {
    let running = running()?;
    let asyncio = coroutine.py().import("asyncio")?;
    if !asyncio
        .call_method1("iscoroutine", (coroutine,))?
        .is_truthy()?
    {
        let message = format!("{} is not a coroutine", coroutine.repr()?);
        return Err(PyTypeError::new_err(message));
    }
    if physical && (return_after.is_some() || maxwait.is_some()) {
        return Err(PyValueError::new_err(spawn_refusal::PHYSICAL_WITH_OPTION));
    }
    let refusals = [
        (return_after, spawn_refusal::NEGATIVE_RETURN_AFTER),
        (maxwait, spawn_refusal::NEGATIVE_MAXWAIT),
    ];
    for (duration, refusal) in refusals {
        if duration.is_some_and(|duration| duration.0 < Time::ZERO) {
            return Err(PyValueError::new_err(refusal));
        }
    }
    *UNFINISHED_COROUTINE_COUNT.lock().unwrap() += 1;
    let mut worker_coroutine = WorkerCoroutine(Some(coroutine.clone().unbind()));
    let mut external_task = running.node.spawn(async move {
        let coroutine = worker_coroutine.0.take().expect("a future runs once");
        let outcome = Python::attach(|py| {
            let worker_coroutines = py.import("raio._py.worker_coroutines")?;
            Ok(worker_coroutines
                .call_method1("run", (coroutine,))?
                .unbind())
        });
        // The thread has released the interpreter and does not use it again for this coroutine.
        drop(worker_coroutine);
        SpawnOutcome(outcome)
    });
    if let Some(return_after) = return_after {
        external_task = external_task.return_after(return_after.0);
    }
    if let Some(maxwait) = maxwait {
        external_task = external_task.maxwait(maxwait.0);
    }
    if physical {
        external_task = external_task.physical();
    }
    let outcome = async move { external_task.await.0 };
    Ok(spawn_task(&running, Box::pin(outcome)))
}

/// Start a coroutine as another task of this node, on the node's thread.
#[pyfunction]
fn spawn_internal(coroutine: &Bound<'_, PyAny>) -> PyResult<Task> {
    Ok(spawn_task(&running()?, to_future(coroutine)?))
}

/// Wait until every coroutine on a worker thread has finished, for at most `limit_seconds`.
/// Return whether all have finished.
#[pyfunction]
fn wait_for_worker_coroutines(py: Python<'_>, limit_seconds: f64) -> bool {
    // The worker threads need the interpreter to finish their coroutines.
    py.detach(|| {
        let limit = Duration::from_secs_f64(limit_seconds);
        let unfinished_count = UNFINISHED_COROUTINE_COUNT.lock().unwrap();
        let (unfinished_count, _) = COROUTINE_FINISHED
            .wait_timeout_while(unfinished_count, limit, |count| *count > 0)
            .unwrap();
        *unfinished_count == 0
    })
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Task>()?;
    module.add_function(wrap_pyfunction!(spawn, module)?)?;
    module.add_function(wrap_pyfunction!(spawn_internal, module)?)?;
    module.add_function(wrap_pyfunction!(wait_for_worker_coroutines, module)?)?;
    Ok(())
}
