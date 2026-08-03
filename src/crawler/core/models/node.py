"""The :class:`NodeInfo` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import NodeStatus
from crawler.core.value_objects import NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeInfo:
    """Descriptive record of a crawler node known to the cluster.

    Attributes:
        node_id: Stable identifier of the node.
        host: Hostname or address the node is reachable on.
        port: Port of the node's status endpoint.
        status: Current liveness classification of the node.
        joined_at: UTC time at which the node joined the cluster.
    """

    node_id: NodeID
    host: str
    port: int
    status: NodeStatus
    joined_at: datetime
