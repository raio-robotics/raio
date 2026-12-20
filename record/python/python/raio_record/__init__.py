"""raio_record: recording and replay of a raio node, as two plugins.

A `Recorder` writes every event that enters its node to a file. A `Replayer` runs the node again
on the events of such a file, in place of the node's connections, of the threads that feed its
actions and of its spawned coroutines.
"""

from __future__ import annotations

import os

import raio

from . import _rs

__all__ = ["Recorder", "Replayer"]


class Recorder(raio.Plugin):
    """Records a node: writes each event that the node gets to the file at `path`.

    Each event is written with the timestamp at which the node handles it.
    """

    def __init__(self, path: str | os.PathLike) -> None:
        self.path = os.fspath(path)
        self._writer = None  # writes the file, from the start of the node on

    def __repr__(self):
        return f"Recorder({self.path!r})"

    def on_start(self, node):
        self._writer = _rs.RecordingWriter(self.path, node.ports)

    def on_input(self, port, timestamp, value_timestamp, value):
        self._writer.on_input(port, timestamp, value_timestamp, value)

    def on_action(self, port, timestamp, value):
        self._writer.on_action(port, timestamp, value)

    def on_close(self, port, timestamp):
        self._writer.on_close(port, timestamp)

    def on_result(self, spawn, timestamp, value):
        self._writer.on_result(spawn, timestamp, value)

    def on_shutdown(self, timestamp):
        self._writer.on_shutdown(timestamp)


class Replayer(raio.Plugin):
    """Replays a node: supplies the node with the events of the recording at `path`.

    The node gets each event at its recorded timestamp.
    """

    def __init__(self, path: str | os.PathLike) -> None:
        self.path = os.fspath(path)

    def __repr__(self):
        return f"Replayer({self.path!r})"

    def on_start(self, node):
        node.supply_events(_rs.read_events(self.path, node.ports))
