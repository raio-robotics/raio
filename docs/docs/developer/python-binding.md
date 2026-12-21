---
sidebar_position: 3
---

# The Python Binding

## Two Halves

The binding has two halves. The Python half, in `python/python/raio`, provides `Node`, the ports, `connect`, and `run`: it describes a node and its tasks. The Rust half, in `python/src`, runs them on the core: each task's coroutine is driven as a Raio task.

## How a Node Reaches Its Process

A node is built in the launcher but runs in a process of its own. `raio.run` pickles each node with cloudpickle, the coordinator hands the node's process its code, and that process rebuilds the node. The core then builds the node's ports and runs its tasks.

Two things follow from this. First, a node must be picklable when `run` is called. A lock, a socket, or a thread created in `__init__` fails with `cannot pickle`. Such things are created inside a task, which runs in the node's own process.

Second, a port works only in its own node, while that node runs. Reading `listener.inp.value` from the launcher raises an error.

## No asyncio in a Task

The core's executor runs a task's coroutine, not an asyncio event loop. A task awaits Raio's own awaitables: `raio.wait`, ports, `select`, `gather`, `timeout`, and a `Task`.

:::note

`asyncio.sleep` in a task raises `RuntimeError: no running event loop`.

:::

## Spawned Coroutines

`raio.spawn` hands its coroutine to `Node::spawn` of the core, inside a future that calls `asyncio.run` for it. A worker thread of the process runs that future: it takes the interpreter lock, and `asyncio.run` makes an event loop for this one coroutine and closes it when the coroutine ends. The node's thread releases the interpreter lock whenever it waits, and the event loop releases it whenever it waits, so the two threads take turns at Python code. A thread that computes in Python gives the lock up only every `5ms`, and not at all during one call of C code that holds it.

The running node is kept per thread, so a function of `raio` that a spawned coroutine calls finds no node and raises `RuntimeError`.

The result returns to the node as the `ExternalTask` of the core, which a task of the node awaits and whose outcome the `Task` holds. That task also keeps the node running until the coroutine has ended.

A node that shuts down or fails leaves `run_node` while its spawned coroutines may still run. The process then cancels each of them through its event loop, with `call_soon_threadsafe`, and waits up to `CANCELLED_COROUTINE_WAIT_SECONDS`, one second, for the worker threads to finish with them. The launcher waits for the process of an ending node without a time limit, so the one second is below any limit. If all coroutines have ended, the process ends as any Python process does.

Otherwise the process flushes its output and ends with `os._exit`, with the exit status that the interpreter would have given. This skips the shutdown of the interpreter, so exit handlers do not run and files are not flushed. The reason is a crash that was observed on Python 3.12, and not on 3.14: when the interpreter shut down while a worker thread ran a coroutine, the process ended with a segmentation fault in place of its exit status.

## Plugins

A plugin is a Python object that `Node.plugin` keeps on the node, so it reaches the node's process with the node. There `run_node` wraps each plugin in a `PyPlugin` and adds it to the node of the core. A `PyPlugin` implements the `Plugin` trait of the core: for each hook that Python has it calls the method of the same name on the Python object, with timestamps as `raio.Time` and values as `bytes`. An error that the method raises unwinds the node's thread as a panic that carries the error, and `run_node` raises it, so the node fails with the error of the plugin.

The `PluginNode` of Python has the name of the node's class as its `name`, and the names that Python has for the ports. A `PyPlugin` checks once, when `run_node` makes it, whether the class of its plugin has an `on_advance` other than the empty one of `raio.Plugin`, and calls into Python at a timestamp only then. A plugin without the hook therefore costs its node no call into Python at a timestamp. An `on_advance` that is set on the object and not on its class is not called.

The outcome of a spawned coroutine is a `Payload` type of the binding, whose serializer pickles the pair that `on_result` gets. A node whose events a plugin supplies drops the future that holds a spawned coroutine without running it. The binding then closes the coroutine, so that Python does not warn that it was never awaited.

See [Plugins](plugins.md) for the interface.

## Building

The binding is built with [maturin](https://www.maturin.rs):

```bash
cd python
maturin develop
python -m pytest tests/
```
