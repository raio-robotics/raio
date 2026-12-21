"""The coroutines that a node runs on worker threads, each in an asyncio event loop of its own."""

from __future__ import annotations

import asyncio
import threading

_lock = threading.Lock()  # Guards the two values below.
_running_tasks: set[asyncio.Task] = set()  # The asyncio task of each coroutine that runs now.
_is_node_ending = False


async def _run_cancellable(coroutine):
    """Await a coroutine as the main task of its event loop, where `cancel_all` finds it."""
    task = asyncio.current_task()
    with _lock:
        if _is_node_ending:
            coroutine.close()
            raise asyncio.CancelledError
        _running_tasks.add(task)
    try:
        return await coroutine
    finally:
        with _lock:
            _running_tasks.discard(task)


def run(coroutine):
    """Run a coroutine to its end in a new event loop. A worker thread calls this."""
    return asyncio.run(_run_cancellable(coroutine))


def cancel_all():
    """Cancel every coroutine that runs, in its own event loop, so that its `finally` blocks run.

    A coroutine that has yet to start does not start. The node's thread calls this when the node
    has ended.
    """
    global _is_node_ending
    with _lock:
        _is_node_ending = True
        for task in _running_tasks:
            task.get_loop().call_soon_threadsafe(task.cancel)
