"""Consistent-hashing adapters.

Provides the concrete :class:`~crawler.core.interfaces.HashRing` and
:class:`~crawler.core.interfaces.OwnershipResolver` implementations, plus the
:class:`HashFunction` abstraction that determines ring placement.
"""

from crawler.infrastructure.hashing.hash_function import (
    SHA256_SPACE_SIZE,
    HashFunction,
    Sha256HashFunction,
)
from crawler.infrastructure.hashing.resolver import HashRingOwnershipResolver
from crawler.infrastructure.hashing.ring import (
    DEFAULT_VIRTUAL_NODES_PER_NODE,
    ConsistentHashRing,
)

__all__ = [
    "DEFAULT_VIRTUAL_NODES_PER_NODE",
    "SHA256_SPACE_SIZE",
    "ConsistentHashRing",
    "HashFunction",
    "HashRingOwnershipResolver",
    "Sha256HashFunction",
]
