"""Human-readable rendering of consistent-hash ring state.

The visualizer reads a :class:`~crawler.core.models.RingSnapshot` and nothing
else — it never imports, calls, or reaches into the ring. See
``docs/Architecture.md`` for why that separation is deliberate.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, final

from crawler.core.models import RingSnapshot

# The SHA-256 keyspace, matching the ring's default hash function. Declared
# here rather than imported from ``crawler.infrastructure.hashing`` because
# the presentation layer does not depend on infrastructure — the visualizer
# takes a snapshot and a keyspace size, not a ring. Callers using a different
# hash function pass ``hash_space_size`` explicitly.
# ``test_default_hash_space_matches_sha256`` pins the two values together.
DEFAULT_HASH_SPACE_SIZE: Final = 1 << 256

_WIDTH: Final = 49
_HEAVY_RULE: Final = "=" * _WIDTH
_LIGHT_RULE: Final = "-" * _WIDTH
_TITLE: Final = "Consistent Hash Ring"

# Ring positions are 256-bit integers — 78 decimal digits, unreadable at a
# glance. Every rendered position is scaled into [0, 10**8) instead, which
# preserves ordering and makes neighbouring positions comparable by eye.
_SCALE_DIGITS: Final = 8
_SCALE: Final = 10**_SCALE_DIGITS

_DEFAULT_MAX_ENTRIES: Final = 32


class RingIssueKind(StrEnum):
    """Categories of problem detectable in a snapshot."""

    EMPTY_RING = "empty-ring"
    DUPLICATE_VIRTUAL_NODE = "duplicate-virtual-node"
    UNSORTED_POSITIONS = "unsorted-positions"


@dataclass(frozen=True, slots=True, kw_only=True)
class RingIssue:
    """A problem found while inspecting a snapshot.

    Attributes:
        kind: Category of the problem.
        detail: Human-readable specifics, including offending entries.
    """

    kind: RingIssueKind
    detail: str

    def __str__(self) -> str:
        return f"{self.kind.value}: {self.detail}"


@dataclass(frozen=True, slots=True, kw_only=True)
class RingStatistics:
    """Derived measurements of a ring's shape.

    Gaps are the arcs between consecutive occupied positions, including the
    arc that wraps past the end of the keyspace back to the first position.
    Because those arcs tile the whole keyspace, ``average_gap`` is always
    ``hash_space_size / ring_size``; it is reported as the reference point
    that ``largest_gap`` and ``smallest_gap`` are judged against.

    Attributes:
        physical_nodes: Number of distinct physical nodes.
        virtual_nodes: Number of virtual nodes.
        virtual_nodes_per_node: Replicas configured per physical node.
        ring_size: Number of *distinct occupied positions*. Lower than
            ``virtual_nodes`` exactly when replicas collide on a position.
        hash_space_size: Size of the keyspace the positions live in.
        lowest_position: Smallest occupied position, or ``None`` if empty.
        highest_position: Largest occupied position, or ``None`` if empty.
        average_gap: Mean arc length between consecutive positions.
        largest_gap: Longest arc; the busiest single replica's share.
        smallest_gap: Shortest arc — ``0`` when two replicas collide.
    """

    physical_nodes: int
    virtual_nodes: int
    virtual_nodes_per_node: int
    ring_size: int
    hash_space_size: int
    lowest_position: int | None
    highest_position: int | None
    average_gap: int
    largest_gap: int
    smallest_gap: int


@final
class RingVisualizer:
    """Renders a :class:`RingSnapshot` as ASCII for debugging and status.

    Three renderings are offered, in decreasing verbosity: :meth:`pretty`
    (spaced-out ring walk), :meth:`compact` (one dense line per virtual
    node), and :meth:`summary` (aggregate statistics only).

    Rendering is a pure function of the snapshot, so output is byte-for-byte
    reproducible — suitable for golden-file comparison and for diffing two
    snapshots taken at different times.
    """

    __slots__ = ("_hash_space_size", "_snapshot")

    def __init__(
        self, snapshot: RingSnapshot, *, hash_space_size: int = DEFAULT_HASH_SPACE_SIZE
    ) -> None:
        """Initialise a visualizer for ``snapshot``.

        Args:
            snapshot: The ring state to render.
            hash_space_size: Size of the keyspace the ring's hash function
                produces. Defaults to the SHA-256 space used by
                ``Sha256HashFunction``. Positions are scaled against this, so
                a mismatch skews spacing statistics without affecting order.

        Raises:
            ValueError: If ``hash_space_size`` is not positive.
        """
        if hash_space_size <= 0:
            raise ValueError(f"hash_space_size must be positive, got {hash_space_size}")
        self._snapshot = snapshot
        self._hash_space_size = hash_space_size

    def validate(self) -> Sequence[RingIssue]:
        """Return every problem detectable in the snapshot, in a stable order.

        Detection never raises: a status surface should be able to *display*
        a malformed ring rather than fail while trying to explain it. The
        renderers call this and surface any findings inline, so a corrupt
        snapshot announces itself instead of being drawn as if healthy.

        Note that two virtual nodes sharing a *position* is legal — the ring
        handles collisions deliberately — so only genuinely duplicated
        ``(node_id, virtual_index)`` identities are reported.
        """
        issues: list[RingIssue] = []
        entries = self._snapshot.virtual_nodes

        if not entries:
            issues.append(
                RingIssue(
                    kind=RingIssueKind.EMPTY_RING,
                    detail="snapshot contains no virtual nodes",
                )
            )

        seen: set[tuple[str, int]] = set()
        duplicates: list[str] = []
        for entry in entries:
            identity = (entry.node_id.value, entry.virtual_index)
            if identity in seen:
                duplicates.append(f"{entry.node_id.value} vn-{entry.virtual_index}")
            seen.add(identity)
        if duplicates:
            issues.append(
                RingIssue(
                    kind=RingIssueKind.DUPLICATE_VIRTUAL_NODE,
                    detail=f"repeated identities: {', '.join(sorted(duplicates))}",
                )
            )

        unsorted_at = [
            index
            for index in range(1, len(entries))
            if entries[index].hash_position < entries[index - 1].hash_position
        ]
        if unsorted_at:
            positions = ", ".join(str(index) for index in unsorted_at[:5])
            suffix = " …" if len(unsorted_at) > 5 else ""
            issues.append(
                RingIssue(
                    kind=RingIssueKind.UNSORTED_POSITIONS,
                    detail=f"position decreases at index {positions}{suffix}",
                )
            )

        return tuple(issues)

    def statistics(self) -> RingStatistics:
        """Return derived measurements of the snapshot's shape."""
        entries = self._snapshot.virtual_nodes
        positions = sorted({entry.hash_position for entry in entries})
        gaps = self._gaps(positions)
        return RingStatistics(
            physical_nodes=len(self._snapshot.nodes),
            virtual_nodes=len(entries),
            virtual_nodes_per_node=self._snapshot.virtual_nodes_per_node,
            ring_size=len(positions),
            hash_space_size=self._hash_space_size,
            lowest_position=positions[0] if positions else None,
            highest_position=positions[-1] if positions else None,
            average_gap=self._hash_space_size // len(positions) if positions else 0,
            largest_gap=max(gaps) if gaps else 0,
            smallest_gap=min(gaps) if gaps else 0,
        )

    def pretty(self, *, max_entries: int = _DEFAULT_MAX_ENTRIES) -> str:
        """Return a spaced-out walk around the ring.

        Args:
            max_entries: Virtual nodes to render before eliding the rest.
                Rings routinely hold hundreds of replicas; the default keeps
                output readable. Pass a larger value to see everything.

        Raises:
            ValueError: If ``max_entries`` is not positive.
        """
        if max_entries <= 0:
            raise ValueError(f"max_entries must be positive, got {max_entries}")

        lines = [_HEAVY_RULE, "", _TITLE, "", _LIGHT_RULE, ""]
        lines.extend(self._issue_lines())

        entries = self._snapshot.virtual_nodes
        if not entries:
            lines.extend(["(empty ring — no virtual nodes)", ""])
        else:
            for entry in entries[:max_entries]:
                lines.extend(
                    [
                        self._scaled(entry.hash_position),
                        "    ↓",
                        f"{entry.node_id.value} (vn-{entry.virtual_index})",
                        "",
                    ]
                )
            remaining = len(entries) - max_entries
            if remaining > 0:
                lines.extend(["...", f"({remaining} more virtual nodes)", ""])

        lines.append(_HEAVY_RULE)
        return "\n".join(lines) + "\n"

    def compact(self) -> str:
        """Return one dense, column-aligned line per virtual node.

        Complete rather than elided — intended for grepping and diffing.
        """
        lines = [
            f"ring ({len(self._snapshot.nodes)} nodes, {len(self._snapshot.virtual_nodes)} vn)"
        ]
        lines.extend(f"! {issue}" for issue in self.validate())

        entries = self._snapshot.virtual_nodes
        if entries:
            width = max(len(str(entry.virtual_index)) for entry in entries)
            node_width = max(len(entry.node_id.value) for entry in entries)
            lines.extend(
                f"{self._scaled(entry.hash_position)} "
                f"{entry.node_id.value:<{node_width}} "
                f"vn-{entry.virtual_index:0{width}d}"
                for entry in entries
            )
        return "\n".join(lines) + "\n"

    def summary(self) -> str:
        """Return aggregate statistics without listing individual replicas."""
        stats = self.statistics()
        lines = [f"{_TITLE} — summary"]
        lines.extend(f"! {issue}" for issue in self.validate())
        lines.extend(
            [
                self._field("Physical nodes", str(stats.physical_nodes)),
                self._field("Virtual nodes", str(stats.virtual_nodes)),
                self._field("Virtual nodes per node", str(stats.virtual_nodes_per_node)),
                self._field("Ring size (positions)", str(stats.ring_size)),
                self._field("Hash range", self._range_text(stats)),
                self._field("Average spacing", self._share_text(stats.average_gap)),
                self._field("Largest gap", self._gap_text(stats.largest_gap, stats.average_gap)),
                self._field("Smallest gap", self._gap_text(stats.smallest_gap, stats.average_gap)),
            ]
        )
        return "\n".join(lines) + "\n"

    def _issue_lines(self) -> list[str]:
        issues = self.validate()
        if not issues:
            return []
        return [f"!  {issue}" for issue in issues] + ["", _LIGHT_RULE, ""]

    def _gaps(self, positions: Sequence[int]) -> list[int]:
        """Return arc lengths between consecutive positions, including the wrap."""
        if not positions:
            return []
        if len(positions) == 1:
            return [self._hash_space_size]
        gaps = [positions[i] - positions[i - 1] for i in range(1, len(positions))]
        gaps.append(self._hash_space_size - positions[-1] + positions[0])
        return gaps

    def _scaled(self, position: int) -> str:
        """Return ``position`` scaled into a fixed-width, order-preserving label."""
        value = position * _SCALE // self._hash_space_size
        return f"{min(max(value, 0), _SCALE - 1):0{_SCALE_DIGITS}d}"

    def _share_text(self, gap: int) -> str:
        share = gap / self._hash_space_size * 100
        return f"{share:.4f}% of ring"

    def _gap_text(self, gap: int, average: int) -> str:
        if average <= 0:
            return self._share_text(gap)
        return f"{self._share_text(gap)} ({gap / average:.2f}x average)"

    @staticmethod
    def _range_text(stats: RingStatistics) -> str:
        if stats.lowest_position is None or stats.highest_position is None:
            return "(empty)"
        return (
            f"{stats.lowest_position * _SCALE // stats.hash_space_size:0{_SCALE_DIGITS}d}"
            f" … "
            f"{stats.highest_position * _SCALE // stats.hash_space_size:0{_SCALE_DIGITS}d}"
            f" (scaled of {stats.hash_space_size.bit_length() - 1}-bit space)"
        )

    @staticmethod
    def _field(label: str, value: str) -> str:
        return f"  {label:<24}{value}"

    def __repr__(self) -> str:
        return (
            f"RingVisualizer(nodes={len(self._snapshot.nodes)}, "
            f"virtual_nodes={len(self._snapshot.virtual_nodes)})"
        )
