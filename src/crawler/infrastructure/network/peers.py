"""Where the other nodes are.

Ownership answers *which* node should crawl a URL; this answers *how to
reach* that node. The two are deliberately different lookups. Ownership is
computed from the ring and changes when membership changes; an address is
deployment configuration and changes when someone moves a process. Conflating
them would put a hostname inside the hash and make ownership depend on where
a node happens to be running.

Addresses are static configuration rather than discovered. Service discovery
is a separate concern with its own failure modes, and until it exists a node
that cannot reach a peer should say "no address configured for node-b" rather
than guess one and fail obscurely somewhere else.
"""

from collections.abc import Mapping
from typing import final

from crawler.core.exceptions import ForwardingError
from crawler.core.value_objects import NodeID

#: The one endpoint a node exposes to its peers.
ENQUEUE_PATH = "/enqueue"


@final
class PeerDirectory:
    """Resolves a node identifier to the URL of its enqueue endpoint."""

    __slots__ = ("_peers",)

    def __init__(self, peers: Mapping[NodeID, str]) -> None:
        """Initialise the directory.

        Args:
            peers: Node identifier to base URL. Trailing slashes are trimmed
                so a base URL configured either way yields one endpoint.
        """
        self._peers = {node: base.rstrip("/") for node, base in peers.items()}

    @classmethod
    def from_config(cls, peers: Mapping[str, str]) -> "PeerDirectory":
        """Build a directory from the configured ``node-id -> base url`` map.

        Raises:
            ValidationError: If a configured key is not a valid node id.
        """
        return cls({NodeID(node_id): base for node_id, base in peers.items()})

    def endpoint_for(self, node: NodeID) -> str:
        """Return the enqueue URL for ``node``.

        Raises:
            ForwardingError: If no address is configured. Permanent by
                construction — it is a deployment gap, not a transient
                outage, so it must not be retried into a delay.
        """
        base = self._peers.get(node)
        if base is None:
            known = ", ".join(sorted(peer.value for peer in self._peers)) or "none"
            raise ForwardingError(
                f"no forwarding address configured for node {node.value!r} (known peers: {known})"
            )
        return f"{base}{ENQUEUE_PATH}"

    def knows(self, node: NodeID) -> bool:
        """Return whether an address is configured for ``node``."""
        return node in self._peers

    @property
    def size(self) -> int:
        """How many peers are configured."""
        return len(self._peers)

    def __repr__(self) -> str:
        return f"PeerDirectory(peers={sorted(peer.value for peer in self._peers)})"
