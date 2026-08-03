"""Hash function abstraction used to place keys on the ring.

The ring depends on the :class:`HashFunction` protocol rather than a concrete
digest, which keeps the placement algorithm testable (tests substitute
functions with engineered collisions) and lets the digest be swapped without
touching ring logic.
"""

import hashlib
from typing import Protocol, final

# SHA-256 emits 32 bytes, so positions span [0, 2**256).
_SHA256_DIGEST_BYTES = 32
SHA256_SPACE_SIZE = 1 << (_SHA256_DIGEST_BYTES * 8)


class HashFunction(Protocol):
    """Maps an arbitrary key to a non-negative ring position.

    Implementations must be deterministic and free of process-level state:
    the same key must hash to the same position in every process and every
    run, or ownership stops being reproducible across the cluster.
    """

    def hash(self, key: str) -> int:
        """Return the ring position of ``key`` as a non-negative integer."""
        ...


@final
class Sha256HashFunction:
    """Default :class:`HashFunction`: the full SHA-256 digest as an integer.

    SHA-256 is used for its uniform output distribution, not its
    cryptographic strength — even spread across the ring is what keeps load
    balanced. The digest is consumed whole (256 bits, big-endian) rather than
    truncated, so distinct keys effectively never share a position; see
    ``ConsistentHashRing`` for how genuine collisions are ordered anyway.

    Keys are encoded as UTF-8, making positions stable across platforms.
    """

    __slots__ = ()

    def hash(self, key: str) -> int:
        """Return the SHA-256 digest of ``key`` as an unsigned integer."""
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return int.from_bytes(digest, byteorder="big", signed=False)
