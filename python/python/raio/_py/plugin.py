"""The interface of a plugin: the hooks at which a node calls its plugins."""

from __future__ import annotations

from typing import NamedTuple

from .._rs.core import PluginNode, Time


class PluginPort(NamedTuple):
    """A port or an action of a node, as a plugin sees it."""

    name: str
    kind: str  # "input", "output" or "action"
    serializers: list[str]  # the names of the port's serializers; an input and an action have one


class Plugin:
    """A plugin of a node, which `Node.plugin` adds. A subclass overrides the hooks that it uses.

    A plugin travels to the process of its node with the node, so it can be pickled as a node can.
    A message names a plugin by its `repr`.
    A port is named by its position among the ports and actions of the node. A value is the bytes
    that the serializer of its port made: the serializer of the connection for an input, and
    pickle for an action and for a result.
    The hook of an event is called when the event arrives, before the node handles it. A node that
    has finished or shut down has no further event. An error that a hook raises stops the node.
    """

    def on_start(self, node: PluginNode) -> None:
        """The node starts: it has its ports and is not yet connected."""

    def on_input(self, port: int, timestamp: Time, value_timestamp: Time, value: bytes) -> None:
        """A value arrived on an input port. The node handles it at `timestamp`.

        The value was sent for `value_timestamp`, which is earlier than `timestamp` if the value
        is late.
        """

    def on_action(self, port: int, timestamp: Time, value: bytes) -> None:
        """A value arrived on an action. The node handles it at `timestamp`."""

    def on_close(self, port: int, timestamp: Time) -> None:
        """The closing of an input port or of an action arrived.

        The node handles it at `timestamp`: the time of its wall clock, or one microstep after
        the last value of the port that still waits, if that is later. The tasks that wait for the
        port resume there, and the port is closed from then on.
        """

    def on_advance(self, timestamp: Time, wall_clock: Time) -> None:
        """The node moves to `timestamp`, which it handles next.

        `wall_clock` is the time of the node's wall clock at that moment: the node is
        `wall_clock - timestamp` behind.
        """

    def on_result(self, spawn: int, timestamp: Time, value: bytes) -> None:
        """The result of a spawned coroutine arrived, or the error that the coroutine raised.

        `spawn` counts the calls of `raio.spawn` from zero. The node handles the result at
        `timestamp`.
        """

    def on_shutdown(self, timestamp: Time) -> None:
        """The node shuts down at `timestamp`, with its app or on an interrupt.

        A node that finished on its own before does not shut down again.
        """

    def on_end(self) -> None:
        """The run of the node has ended."""
