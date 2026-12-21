---
sidebar_position: 4
---

# Consistency and Availability

A distributed system cannot always be both consistent and available. Raio lets you choose between the two for each connection.

## The Trade-Off

A connection keeps an app **consistent**: a receiver never runs ahead of what its senders have promised, so the order of events is the same on every run. The price is **availability**: a node that waits for a slow sender does not advance.

Each of the following gives up some of one for the other.

## Connections

A plain connection is fully consistent. The receiver sees the same events at the same timestamps on every run, and it waits for its sender to finish each timestamp before it handles that timestamp itself.

## Delays

A connection with a **delay** is still deterministic, but the receiver may run ahead of its sender by up to the delay. The cost is that each value arrives that much later in logical time.

A delay suits a slow sender that feeds a fast loop. Suppose a planner takes tens of milliseconds to compute and feeds a control loop that must not stall. A delay on the planner's output, longer than the planner's slowest step, lets the control loop keep its rate. The control loop then acts on a plan that is one delay old.

## Maxwait

A connection with a **maxwait** is consistent for as long as its sender keeps up, and available when it does not. The receiver waits for the sender no longer than the maxwait on the wall clock. A value is late when the receiver is at or past the timestamp that the value was sent for: the receiver handles it at a later timestamp, and which values are late differs between runs.

A maxwait suits a sender that is fast enough most of the time. A control loop that takes its plan over a connection with a maxwait of `10ms` is held back by at most `10ms` when the planner is slow, and it can tell a late plan by its timestamp.

## Physical Connections

A **physical connection** is fully available: the receiver never waits for the sender. Each value gets its timestamp from the receiver's wall clock when it arrives, so the timestamps differ between runs.

A physical connection suits input that should never hold a node back, such as an operator's commands to a controller.

## Actions

An **action** is handled when its value arrives, and nothing waits for it. Like a physical connection, it gives up determinism for its own timestamp, which comes from the wall clock.

## Worker Threads

The result of work on a **worker thread** offers the same choices as a value of a connection. By default the node waits for the result at the timestamp of the call, which is fully consistent. A `return_after` lets the node run ahead of the work by that much, as a delay does. A maxwait limits the wait: the node then handles the timestamp of the result without it, and a result that arrives after that is late. A physical result never holds the node back, and gets its timestamp from the wall clock.

## Shutdown

The same choice appears when an app shuts down. A **shutdown request** is consistent: every node shuts down at one timestamp, and the nodes run on until that timestamp. An **interrupt** is available: every node shuts down at once, and the nodes stop at different timestamps.
