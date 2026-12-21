---
sidebar_position: 1
---

# Python API

The package is installed as `raio-py` and imported as `raio`. Everything below is available from the top-level module:

```python
import raio
from raio import Action, InputPort, Node, OutputPort, reaction, task
```

## Nodes

A node is a class that inherits from `Node`. Its ports are class attributes, its settings are the arguments of `__init__`, and its work is in methods marked as tasks or reactions.

| | |
|---|---|
| `Node` | The base class of every node. |
| `@task` | Runs an `async` method when the node starts. |
| `@reaction(*triggers)` | Runs a method once per timestamp at which a trigger has a value. A trigger is an input port or an action of the node. |
| `def shutdown(self)` | Runs once when the node shuts down. |
| `RustNode` | The base class of a node written in Rust. The subclass declares the ports and a `start(node_id, coordinator_endpoint)` method that returns the program's `subprocess.Popen`. |
| `node.maxwait(d)` | Sets the maxwait of a node instance, before `raio.run`: every connection into the node that is not physical and has no maxwait of its own takes `d`. |
| `node.plugin(plugin)` | Adds a [plugin](#plugins) to a node instance, before `raio.run`. The node calls its plugins in the order in which they were added. A `RustNode` raises `TypeError`: it takes its plugins in its own program. |

## Ports

A port is declared with the type of its values in brackets, as in `OutputPort[str]()`. A port can be used only by its own node, while that node runs.

| | |
|---|---|
| `OutputPort[T]()` | Sends at most one value per timestamp to every connected input. |
| `out.set(value)` | Sets the value sent when the current timestamp completes. |
| `out.reset()` | Clears the value set at the current timestamp. |
| `InputPort[T]()` | Receives the values of one connected output. |
| `Action[T]()` | Receives values sent from any thread, as physical events. |
| `action.send(value)` | Delivers a value at a new physical timestamp. |
| `action.close()` | Ends the action after the values already sent. |

Input ports and actions are read in the same way:

| | |
|---|---|
| `port.value` | The latest value, or `None` before the first one. |
| `port.timestamp` | The timestamp of the latest value, or `Time.NEVER` before the first one. A late value has a timestamp earlier than `raio.now()`. |
| `port.present` | `True` if a value arrived at the current timestamp. |
| `port.closed` | `True` once the port has closed: no more values will arrive. |
| `await port` | The next value after the current timestamp. Raises `raio.Closed` if the port closes. |
| `async for value in port` | Every value until the port closes. |

## Apps

An app is built by connecting the ports of node instances and passing the nodes to `raio.run`.

| | |
|---|---|
| `raio.connect(out, inp)` | Sends every value of an output port to an input port. |
| `raio.connect(out, inp, delay=d)` | The same, with each value `d` later in logical time. |
| `raio.connect(out, inp, maxwait=d)` | The receiver waits for the sender no longer than `d` on the wall clock. A value is late when the receiver is at or past its timestamp: the receiver handles it one microstep after its current timestamp. Takes precedence over the maxwait of the receiver's node. |
| `raio.connect(out, inp, physical=True)` | Each value gets its timestamp from the receiver's clock on arrival. Takes no delay and no maxwait. |
| `raio.connect(out, inp, serializer=s)` | Uses `s` in place of pickle for this connection. |
| `raio.run(*nodes)` | Runs each node in its own process until all finish. |
| `raio.run(*nodes, fast_forward=True)` | The same, without waiting for the wall clock. A maxwait has no effect on a Python node. A `RustNode` does not run in fast-forward mode, and keeps its maxwait. |
| `raio.diagram(path, *nodes)` | Draws the nodes and their connections to an SVG file. |

## Time and Waiting

These functions are called from a task or a reaction of a running node.

| | |
|---|---|
| `await raio.wait(duration)` | Waits for a logical duration and returns the new timestamp. |
| `raio.now()` | The current logical timestamp of the node. |
| `raio.physical_now()` | The wall-clock time since the node started. |
| `await raio.select(a, b)`, `await raio.select(x=a, y=b)` | Waits for the first to finish and drops the others. With names, returns a dict of the one that finished. |
| `await raio.gather(a, b)` | Awaits everything concurrently and returns the results in order. |
| `await raio.timeout(duration, awaitable)` | Awaits something, or raises `TimeoutError` once the logical duration has passed. |
| `raio.spawn_internal(coroutine)` | Starts a coroutine as another task of the node, on the node's thread. Returns a `Task`. |
| `raio.spawn(coroutine)` | Runs a coroutine on a worker thread, in an asyncio event loop of its own, and starts it at once. Returns a `Task`. The result is for the timestamp of the call, and the node stays at that timestamp until it has the result, also when no task awaits it. |
| `raio.spawn(coroutine, return_after=d)` | The same, with the result for the timestamp of the call plus `d`. The node handles that timestamp only once it has the result. |
| `raio.spawn(coroutine, maxwait=w)` | Limits the wait for the result: the node handles the timestamp of the result, or a later one, once the wall clock has reached that timestamp plus `w`. A result that arrives after the node has handled its timestamp is late, and the node handles it one microstep after its current timestamp. |
| `raio.spawn(coroutine, physical=True)` | The result gets the node's wall clock at its arrival as its timestamp. The node never waits for it. Takes no `return_after` and no `maxwait`. |
| `await task`, `task.done()` | The result of the coroutine of a `Task`, and whether the coroutine has finished. An error in the coroutine is raised in the tasks that await the `Task` when the error is raised, and fails the node if no task awaits it then. |
| `raio.request_shutdown()` | Asks every node to shut down one microstep after the timestamp of the call. If a node is at or past that timestamp when the coordinator asks it, every node shuts down one microstep after the latest timestamp of such a node. |
| `raio.request_shutdown_after(delay)` | Asks every node to shut down at the timestamp of the call plus `delay`, a `Time` above zero. The app shuts down at that timestamp in every run if `delay` is longer than the time by which the caller is behind its wall clock plus the time that the request takes to reach every node. If a node is at or past the timestamp when the coordinator asks it, the app shuts down later, as for `request_shutdown`, and one line on the standard error says so, such as `warning: the app shuts down at (50ms, 1) and not at 21ms as requested: node 2 was at or past 21ms when it was asked`. See [Shutdown After a Delay](../tutorial/shutdown.md#shutdown-after-a-delay). |

:::note

Tasks do not run on an asyncio event loop. `asyncio.sleep` and libraries built on asyncio do not work inside a task. They work in a coroutine that `raio.spawn` runs, which in turn cannot use the ports of the node or the functions of `raio`. Such a coroutine runs in parallel with the node's tasks only while it waits or runs code that releases the interpreter lock; see [Worker Threads](../tutorial/worker-threads.md).

:::

## Time Values

A `Time` is a timestamp or a duration. It is made by multiplying a number by a unit, as in `20 * MS`.

| | |
|---|---|
| `NS`, `US`, `MS`, `S`, `SECOND`, `MINUTE`, `HOUR` | The units. |
| `Time(nanos, microstep)` | A time from its two parts. |
| `time.nanos`, `time.microstep` | The two parts. |
| `Time.ZERO`, `Time.NEVER`, `Time.FOREVER` | Zero, before every timestamp, and after every timestamp. |

## Serializers

A **serializer** converts the values of a connection to and from bytes. Connections between Python nodes use pickle by default.

| | |
|---|---|
| `MessagePack()` | Serializes what Python nodes and Rust nodes both read. Used automatically between a Python node and a Rust node. |
| Your own | Any object with `serialize(value) -> bytes` and `deserialize(data) -> value`. |

## Plugins

A plugin is an instance of a subclass of `Plugin`, which overrides the hooks that it uses. It travels to the process of its node with the node, so it is picklable when the app starts. An error that a hook raises fails the node. See [Plugins](../developer/plugins.md).

| | |
|---|---|
| `Plugin` | The base class of every plugin. Each hook does nothing unless the subclass overrides it. |
| `on_start(self, node)` | The node starts. `node` is a `PluginNode`. |
| `on_advance(self, timestamp, wall_clock)` | The node moves to `timestamp`, which it handles next. `wall_clock` is the time of its wall clock at that moment, so the node is `wall_clock - timestamp` behind. |
| `on_input(self, port, timestamp, value_timestamp, value)` | A value arrived on an input port. It is queued at `timestamp` and was sent for `value_timestamp`. `value` is the `bytes` that the connection carried. |
| `on_action(self, port, timestamp, value)` | A value arrived on an action. `value` is its pickle. |
| `on_close(self, port, timestamp)` | The closing of an input port or of an action arrived. The port closes at `timestamp`, which is the time of the node's wall clock, or one microstep after the last value that still waits on the port, if that is later: the tasks that wait for it resume there, and `port.closed` is true from then on. |
| `on_result(self, spawn, timestamp, value)` | The result of the coroutine of the `spawn`-th call of `raio.spawn`, counted from zero, arrived. `value` is the pickle of `(True, result)` or of `(False, error)`. |
| `on_shutdown(self, timestamp)` | The node shuts down with its app or on an interrupt. Not called for a node that finished on its own before. |
| `on_end(self)` | The run of the node has ended. |
| `node.ports` | In `on_start`: a `PluginPort` for each port and action, in the order of their declaration. A hook names a port by its position in this list. |
| `PluginPort` | A named tuple of the `name` of a port, its `kind`, which is `"input"`, `"output"` or `"action"`, and its `serializers`: the names of the serializers of the port, one for each connection of an output. |
| `node.name`, `node.node_id` | In `on_start`: the name of the node, which is the name of its class, and its number in the app, as a diagram shows them. |
| `node.coordinator_endpoint` | In `on_start`: the address of the coordinator of the app, which every node of one run has. |
| `node.is_fast_forward` | In `on_start`: whether the app runs in fast-forward mode. |
| `node.supply_events(events)` | In `on_start`: supplies every event of the node. An event is a tuple of the name of a hook and its arguments, such as `("on_action", port, timestamp, value)`. The hooks are `on_input`, `on_action`, `on_close`, `on_result` and `on_shutdown`. A node takes one plugin that supplies events. |

## Recording

`Recorder` and `Replayer` are plugins of the package `raio-record-py`, imported as `raio_record`. See [Recording and Replay](../tutorial/recording.md).

| | |
|---|---|
| `Recorder(path)` | Writes each event that its node gets to the file at `path`, with the timestamp at which the node handles it. |
| `Replayer(path)` | Supplies its node with the events of the recording at `path`, each at its recorded timestamp. A recording that does not fit the ports and serializers of the node raises `RuntimeError` at the start of the node. |

## Telemetry

`Telemetry` is a plugin of the package `raio-telemetry-py`, imported as `raio_telemetry`. See [Telemetry](../tutorial/telemetry.md).

| | |
|---|---|
| `Telemetry()` | Shows the lag of its node at each timestamp as a line in a plot of the Rerun viewer that runs at `127.0.0.1:9876`. In fast-forward mode it shows nothing. If no viewer answers at the start of the node, it shows nothing either and says so on the standard error. |
| `Telemetry(viewer=address)` | Sends to the viewer at `address`, a host and a port such as `"192.168.1.20:9876"`. An address of another form raises `ValueError` at the start of the node. |
| `raio_telemetry.DEFAULT_VIEWER_ADDRESS` | `"127.0.0.1:9876"`. |

## Version

`raio.__version__` is the version of the package. A build from a git checkout appends its commit hash, as in `0.2.0+abc1234`.
