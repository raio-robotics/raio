"""raio_telemetry: the lag of raio nodes as a live plot in the Rerun viewer, as a plugin.

A node is behind when its wall clock has passed the timestamp that the node is handling. A
`Telemetry` measures this lag each time its node moves to a timestamp, and sends it to a Rerun
viewer that already runs. The viewer shows one plot of lag against timestamp, with one line for
each node of the run that has the plugin.
"""

from __future__ import annotations

import raio

from . import _rs

__all__ = ["DEFAULT_VIEWER_ADDRESS", "Telemetry"]

# The address at which a Rerun viewer on this machine listens, unless it got another port.
DEFAULT_VIEWER_ADDRESS: str = _rs.DEFAULT_VIEWER_ADDRESS


class Telemetry(raio.Plugin):
    """Shows the lag of a node as a line in a plot of the Rerun viewer at the address `viewer`.

    The lag of a node at a timestamp is the wall clock of the node at the moment when it moves to
    the timestamp, minus the timestamp. In fast-forward mode, and if no viewer runs at the start
    of the node, the plugin shows nothing.
    """

    def __init__(self, viewer: str = DEFAULT_VIEWER_ADDRESS) -> None:
        self.viewer = viewer
        self._lag_line = None  # the line of the node, while the node runs and a viewer shows it

    def __repr__(self):
        return f"Telemetry(viewer={self.viewer!r})"

    def on_start(self, node):
        # In fast-forward mode the wall clock does not pace the node, so there is no lag.
        if not node.is_fast_forward:
            self._lag_line = _rs.LagLine.connect(
                self.viewer, node.name, node.node_id, node.coordinator_endpoint
            )

    def on_advance(self, timestamp, wall_clock):
        if self._lag_line is not None:
            self._lag_line.add(timestamp, wall_clock)

    def on_end(self):
        if self._lag_line is not None:
            self._lag_line.finish()
