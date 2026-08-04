"""Redis key layout.

Every key the crawler touches is built here, so the keyspace can be read off
one file rather than reconstructed from scattered f-strings.

The seen-URL filter is the one exception, and deliberately: its key is
configuration (``CRAWLER_BLOOM_KEY``) rather than a derived name, because a
deployment may want two crawls to share a namespace or to keep separate
filters per corpus. Durable frontier storage remains absent, awaiting its own
milestone.
"""

from typing import Final

from crawler.core.exceptions import ValidationError
from crawler.core.value_objects import DomainName, NodeID

HEARTBEAT_PREFIX: Final = "heartbeat:"
DOMAIN_RATE_PREFIX: Final = "domain_rate:"

#: Set of node identifiers currently in the cluster. Membership only — never
#: domain assignments, which each node computes locally from this set.
RING_NODES_KEY: Final = "ring:nodes"

#: Pattern for scanning heartbeat entries.
HEARTBEAT_SCAN_PATTERN: Final = f"{HEARTBEAT_PREFIX}*"


def heartbeat_key(node_id: NodeID) -> str:
    """Return the key holding ``node_id``'s most recent heartbeat."""
    return f"{HEARTBEAT_PREFIX}{node_id.value}"


def domain_rate_key(domain: DomainName) -> str:
    """Return the key holding ``domain``'s token-bucket state."""
    return f"{DOMAIN_RATE_PREFIX}{domain.value}"


def node_id_from_heartbeat_key(key: str) -> NodeID:
    """Return the node identifier embedded in a heartbeat ``key``.

    Raises:
        ValidationError: If the key is not a heartbeat key, or the embedded
            identifier is not a valid :class:`NodeID`.
    """
    if not key.startswith(HEARTBEAT_PREFIX):
        raise ValidationError(f"not a heartbeat key: {key!r}")
    return NodeID(key[len(HEARTBEAT_PREFIX) :])
