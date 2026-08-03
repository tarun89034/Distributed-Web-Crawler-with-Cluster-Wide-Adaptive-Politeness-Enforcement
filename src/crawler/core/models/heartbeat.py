"""The :class:`Heartbeat` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.value_objects import NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class Heartbeat:
    """A single liveness signal emitted by a node.

    Attributes:
        node_id: The node that emitted the heartbeat.
        sequence: Monotonically increasing counter per node; lets receivers
            detect reordered or duplicated signals.
        sent_at: UTC time at which the node emitted the heartbeat.
    """

    node_id: NodeID
    sequence: int
    sent_at: datetime
