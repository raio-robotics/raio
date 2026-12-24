---
sidebar_position: 5
---

# Failure and Shutdown

The [Shutdown](../tutorial/shutdown.md) tutorial shows what follows from the side of a program.

## How an App Ends

An app ends in one of these ways:

- **Completion**: every node has finished its tasks.
- **Shutdown request**: a node calls `request_shutdown` or `request_shutdown_after`, and every node shuts down at one timestamp.
- **Interrupt**: the user presses Ctrl-C, and every node shuts down at once.
- **Failure**: a node fails, and the coordinator shuts down the others.

In each case, every node that has a shutdown method runs it once.

A shutdown request names its timestamp: one microstep after the timestamp of the call, or that timestamp plus a delay. Every node that is before the requested timestamp runs on until it. A node that has already reached it cannot shut down there, so the app then shuts down later, one microstep after the latest timestamp of such a node. Outside [fast-forward mode](time.md#fast-forward) a node never runs ahead of its wall clock. A delay that is longer than the time the request takes to reach every node therefore gives the same shutdown timestamp in every run, as long as the node that asks keeps up with its wall clock. See [Shutdown After a Delay](../tutorial/shutdown.md#shutdown-after-a-delay).

A node that shuts down at once, on an interrupt or on the failure of another node, shuts down at the time of its wall clock, or at the timestamp of its next event if that is earlier. The next event is the earliest of what the node has still to handle: a value, a result or a closing that waits in the node, or one of its timers. A node holds such an event behind its wall clock while it waits for a sender or for a result. The node does not wait for that event and does not handle it. So such a node never goes past an event without handling it.

## Heartbeats

The coordinator has to know that each node is alive. A running node sends it a **heartbeat** twice a second. A node whose process exits with an error has failed, and so has a node from which the coordinator has not heard for five seconds.

It follows that nothing in a node may block its thread for that long: not a task, a reaction, or its shutdown method. Blocking work belongs on a [worker thread](../tutorial/worker-threads.md), or in a thread that reports through an action. In Python this holds for work that releases the interpreter lock while it blocks, as waiting and I/O do: a call that holds the lock on any thread of the process [blocks the node's thread](../tutorial/worker-threads.md#the-interpreter-lock) too.

## Failure

When a node fails, the coordinator shuts down the other nodes, and the launcher reports the node that failed. An app does not carry on without one of its nodes.

A node that loses its coordinator shuts down at once, on its own.

## Closed Ports

When a node finishes on its own, its output ports **close**. A receiver sees this on the connected input port: a loop over the port's values ends, and a reaction stops once every port that triggers it has closed. In Python, `await port` on a closed port raises `raio.Closed`; in Rust, `wait()` returns `None`.

The closing arrives at the receiver as an event. Its timestamp is the time of the receiver's wall clock, or one microstep after the last value of the port that still waits in the receiver, if that is later. A receiver whose current timestamp is ahead of its wall clock, as it can be in fast-forward mode, takes one microstep after its current timestamp in place of the wall clock. The port closes at the timestamp of the closing: the tasks that wait for it resume there. The closing of an action works the same way.
