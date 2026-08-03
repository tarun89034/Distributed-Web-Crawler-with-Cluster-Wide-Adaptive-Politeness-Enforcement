"""Shared helpers for hash-ring tests.

Provides deterministic domain generation and engineered ``HashFunction``
implementations that let tests drive ring placement precisely — real SHA-256
positions are uniform by design and cannot be steered into the collision and
wraparound cases that need covering.
"""

import random
from collections.abc import Mapping
from dataclasses import dataclass, field

from crawler.core.value_objects import DomainName, NodeID

# Fixed seed: every statistical assertion in the suite must be reproducible.
DEFAULT_SEED = 20260803

_TLDS = ("com", "org", "net", "io", "dev")


def make_domains(count: int, *, seed: int = DEFAULT_SEED) -> tuple[DomainName, ...]:
    """Return ``count`` distinct pseudo-random domains, reproducible per seed."""
    rng = random.Random(seed)
    seen: set[str] = set()
    domains: list[DomainName] = []
    while len(domains) < count:
        label = "".join(rng.choices("abcdefghijklmnopqrstuvwxyz", k=rng.randint(4, 12)))
        name = f"{label}.{rng.choice(_TLDS)}"
        if name in seen:
            continue
        seen.add(name)
        domains.append(DomainName(name))
    return tuple(domains)


def make_nodes(count: int) -> tuple[NodeID, ...]:
    """Return ``count`` deterministically named node identifiers."""
    return tuple(NodeID(f"node-{index:02d}") for index in range(count))


@dataclass(frozen=True, slots=True)
class ConstantHashFunction:
    """Maps every key to the same position, forcing total collision."""

    position: int = 42

    def hash(self, key: str) -> int:
        """Return the fixed position, ignoring ``key``."""
        return self.position


@dataclass(frozen=True, slots=True)
class ScriptedHashFunction:
    """Maps known keys to chosen positions, for exact ring layouts.

    Unlisted keys fall back to ``default``, which keeps tests focused on the
    handful of positions they actually care about.
    """

    positions: Mapping[str, int] = field(default_factory=dict)
    default: int = 0

    def hash(self, key: str) -> int:
        """Return the scripted position for ``key``, or ``default``."""
        return self.positions.get(key, self.default)
