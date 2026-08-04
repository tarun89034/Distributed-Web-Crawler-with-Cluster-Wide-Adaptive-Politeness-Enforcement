"""The :class:`Heartbeat` model."""

from dataclasses import dataclass
from datetime import datetime
from typing import Final

from crawler.core.domain import NodeStatus
from crawler.core.value_objects import NodeID

#: Reported when a heartbeat carries no version — a node from a release that
#: predates the field, or a construction that did not care. Distinct from an
#: empty string, which would read as "declared, and blank".
UNKNOWN_VERSION: Final = "unknown"


@dataclass(frozen=True, slots=True, kw_only=True)
class Heartbeat:
    """A single liveness signal emitted by a node.

    Everything here is a *declaration by the node about itself*. Nothing in a
    heartbeat is a judgement about any other node, and nothing in it is a
    judgement about whether this node is healthy — a node that is failing in
    every way that matters can still publish a well-formed heartbeat.
    Deciding what a heartbeat's presence or absence means belongs to failure
    detection, which is a later milestone.

    Attributes:
        node_id: The node that emitted the heartbeat.
        sequence: Monotonically increasing counter per node; lets receivers
            detect reordered or duplicated signals.
        sent_at: UTC time at which the node emitted the heartbeat.
        status: The node's own account of its lifecycle state. In practice a
            published heartbeat says ``ACTIVE``: a node cannot honestly
            declare itself ``SUSPECTED`` or ``DEAD``, because both are
            conclusions *observers* reach about a node that has stopped
            speaking. The field exists so a node can announce a state it
            genuinely knows — draining before a planned shutdown, say —
            rather than leaving observers to infer it from silence.
        version: The release the node is running, for spotting a cluster
            mid-upgrade. Defaults to :data:`UNKNOWN_VERSION`.
    """

    node_id: NodeID
    sequence: int
    sent_at: datetime
    status: NodeStatus = NodeStatus.ACTIVE
    version: str = UNKNOWN_VERSION
