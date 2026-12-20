---
sidebar_position: 2
---

# Determinism

An app in Raio is **deterministic**: every run sees the same events at the same timestamps in the same order, however fast or slow each process happens to be.

## Why It Matters

A robot's software is many processes that run at different speeds. If the result depends on which message happened to arrive first, a bug may show once in a thousand runs and never under a debugger. With determinism, a run can be repeated: the same inputs give the same behavior, in a test as on the robot.

## Promises

Every value carries the timestamp at which its sender set it. That alone is not enough, because a receiver must also know that nothing earlier is still on its way.

So with every timestamp, a node gives each of its receivers a **promise**: the earliest timestamp at which it may send again. A receiver handles a timestamp only once the promise of each of its senders is beyond that timestamp. It therefore never handles a timestamp while an earlier value could still arrive.

A connection with a **maxwait** limits this wait on the wall clock. A receiver that goes on without its sender promises its own receivers nothing later than one microstep after its current timestamp, which is where it handles a value that arrives late.

## The First Promise

Before a sender has made its first promise, a receiver has one that the coordinator works out from the graph: nothing arrives over a connection until the delay of that connection has passed.

This is what lets a loop of connections start: one of its nodes has to act before the delay in the loop has passed. A loop without a delay makes progress only if one of its connections is physical or has a maxwait. With a maxwait, every value that arrives over that connection is late.

## Where Determinism Ends

Some events come from outside the app, and their timestamps come from the wall clock:

- A value sent to an **action** gets the time at which it arrives.
- A value sent over a **physical connection** gets the time of the receiver's clock when it arrives.
- A **physical result** of a worker thread gets the time at which it arrives.
- The **closing** of an input port or of an action gets the time of the node's clock when it arrives.
- An **interrupt** (Ctrl-C) stops each node at once: at the time of its clock, or at the timestamp of its next event if that is earlier.

The timestamps of such **physical events** differ from one run to the next. What follows from a physical event is deterministic again. Given the same events at the same timestamps, the app does the same. A [recording](../tutorial/recording.md) of a node holds its events with their timestamps, so the node can be run again on them.

A node does not promise a timestamp that comes from the wall clock. A value that it sends at such a timestamp can therefore be late at its receiver, also on a connection without a maxwait: the receiver is at or past the value's timestamp when the value arrives. The receiver handles a late value one microstep after its current timestamp, and the value keeps its own timestamp.

A connection with a **maxwait** also depends on the wall clock: whether a value is late, and the timestamp at which its receiver then handles it, differ from one run to the next. The same holds for the result of a worker thread that has a maxwait. Without a maxwait, such a result has the same timestamp on every run. Its value is the same on every run only if the work reads nothing that a task changes while the work runs.
