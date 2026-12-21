"""A node's process: it asks the coordinator for its node and runs it until the node finishes."""

from __future__ import annotations

import argparse
import os
import pickle
import signal
import sys
import traceback
from typing import Callable, NamedTuple

import cloudpickle

from .._rs import core
from . import worker_coroutines
from .node import _start
from .utils import buffer_output_by_line, flush_output


# How long the process of a node that has ended waits for the coroutines that it cancelled. One
# that has not ended by then ends with the process.
CANCELLED_COROUTINE_WAIT_SECONDS = 1.0


class _Loaded(NamedTuple):
    """Everything that raio-rs needs to build a node and run it."""

    name: str  # the name of the node
    names: list[str]  # the name of each port, in the order of their positions
    kinds: list[str]  # the kind of each port, in the same order
    serializers: list[tuple]  # (port position, name, serializer) for each connection's choice
    start: Callable[[], list]  # returns the coroutines of the node's tasks
    shutdown: Callable[[], None]
    plugins: list  # the plugins of the node, in the order in which they were added


def _load(code) -> _Loaded:
    """Rebuild the node from the code that the launcher left with the coordinator."""
    path, payload = pickle.loads(code)
    sys.path[:] = path  # The node's classes are imported from where the launcher found them.
    node, serializers = cloudpickle.loads(payload)
    return _Loaded(
        name=type(node).__name__,
        names=[port._name for port in node._ports],
        kinds=[port._kind for port in node._ports],
        serializers=serializers,
        start=lambda: _start(node),
        shutdown=node.shutdown,
        plugins=node._plugins,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--node_id", type=int, required=True)
    parser.add_argument("--coordinator_endpoint", required=True)
    parser.add_argument("--fast_forward", action="store_true")
    args = parser.parse_args()
    # ^C is left to the launcher, which shuts the nodes down through the coordinator.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    buffer_output_by_line()
    error = None
    try:
        core.run_node(args.node_id, args.coordinator_endpoint, _load, args.fast_forward)
    except BaseException as raised:
        error = raised
    # The node has ended. A coroutine that still runs on a worker thread is cancelled, so that
    # its `finally` blocks run.
    worker_coroutines.cancel_all()
    if not core.wait_for_worker_coroutines(CANCELLED_COROUTINE_WAIT_SECONDS):
        # A coroutine has not ended, and the interpreter of Python 3.12 crashes when it shuts
        # down while another thread runs Python code. The process ends without that shutdown.
        # The exit status and what is printed are those of the interpreter.
        if error is None:
            status = 0
        elif not isinstance(error, SystemExit):
            traceback.print_exception(type(error), error, error.__traceback__)
            status = 1
        elif error.code is None or isinstance(error.code, int):
            status = error.code or 0
        else:
            print(error.code, file=sys.stderr)
            status = 1
        flush_output()
        os._exit(status)
    if error is not None:
        raise error


if __name__ == "__main__":
    main()
