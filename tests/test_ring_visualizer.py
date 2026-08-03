"""Tests for ring visualization.

Most cases build a ``RingSnapshot`` by hand rather than from a real ring:
that both pins exact arithmetic and demonstrates the visualizer's
independence from the ring implementation.

Golden files live in ``tests/golden/``. Regenerate them with::

    uv run python scripts/render_ring_golden.py
"""

from collections.abc import Callable
from pathlib import Path

import pytest

from crawler.core.models import RingSnapshot, VirtualNode
from crawler.core.value_objects import NodeID
from crawler.infrastructure.hashing import SHA256_SPACE_SIZE, ConsistentHashRing
from crawler.presentation.status import (
    DEFAULT_HASH_SPACE_SIZE,
    RingIssueKind,
    RingVisualizer,
)

GOLDEN_DIR = Path(__file__).parent / "golden"


def snapshot(
    placements: list[tuple[str, int, int]], *, virtual_nodes_per_node: int = 2
) -> RingSnapshot:
    """Build a snapshot from ``(node_id, virtual_index, position)`` triples."""
    entries = tuple(
        VirtualNode(node_id=NodeID(node), virtual_index=index, hash_position=position)
        for node, index, position in placements
    )
    nodes = tuple(sorted({entry.node_id for entry in entries}, key=lambda n: n.value))
    return RingSnapshot(
        nodes=nodes,
        virtual_nodes=entries,
        virtual_nodes_per_node=virtual_nodes_per_node,
    )


def real_snapshot() -> RingSnapshot:
    """Return a snapshot from a real SHA-256 ring: 2 nodes, 3 replicas each."""
    ring = ConsistentHashRing(virtual_nodes_per_node=3)
    ring.add_node(NodeID("node-00"))
    ring.add_node(NodeID("node-01"))
    return ring.snapshot()


class TestIndependenceFromRing:
    def test_default_hash_space_matches_sha256(self) -> None:
        # The visualizer declares the keyspace itself rather than importing it
        # from infrastructure (presentation must not depend on that layer).
        # Tests may import both, so they are where the two are pinned together.
        assert DEFAULT_HASH_SPACE_SIZE == SHA256_SPACE_SIZE

    def test_renders_a_hand_built_snapshot(self) -> None:
        # No ring, no hash function — the snapshot is the entire input.
        visualizer = RingVisualizer(
            snapshot([("node-a", 0, 100), ("node-b", 1, 500)]), hash_space_size=1000
        )
        output = visualizer.pretty()
        assert "node-a (vn-0)" in output
        assert "node-b (vn-1)" in output

    def test_rejects_non_positive_hash_space(self) -> None:
        with pytest.raises(ValueError, match="hash_space_size"):
            RingVisualizer(snapshot([]), hash_space_size=0)


class TestValidation:
    def test_empty_ring_is_detected(self) -> None:
        issues = RingVisualizer(snapshot([])).validate()
        assert [issue.kind for issue in issues] == [RingIssueKind.EMPTY_RING]

    def test_duplicate_virtual_node_identity_is_detected(self) -> None:
        issues = RingVisualizer(
            snapshot([("node-a", 0, 10), ("node-a", 0, 20)]), hash_space_size=100
        ).validate()
        kinds = [issue.kind for issue in issues]
        assert RingIssueKind.DUPLICATE_VIRTUAL_NODE in kinds
        assert "node-a vn-0" in issues[kinds.index(RingIssueKind.DUPLICATE_VIRTUAL_NODE)].detail

    def test_shared_positions_are_not_reported_as_duplicates(self) -> None:
        # Collisions are legal: the ring orders them deliberately.
        issues = RingVisualizer(
            snapshot([("node-a", 0, 10), ("node-b", 0, 10)]), hash_space_size=100
        ).validate()
        assert issues == ()

    def test_unsorted_positions_are_detected(self) -> None:
        issues = RingVisualizer(
            snapshot([("node-a", 0, 90), ("node-b", 0, 10)]), hash_space_size=100
        ).validate()
        kinds = [issue.kind for issue in issues]
        assert RingIssueKind.UNSORTED_POSITIONS in kinds
        assert "index 1" in issues[kinds.index(RingIssueKind.UNSORTED_POSITIONS)].detail

    def test_healthy_snapshot_reports_nothing(self) -> None:
        assert RingVisualizer(real_snapshot()).validate() == ()

    def test_issues_are_surfaced_in_every_rendering(self) -> None:
        visualizer = RingVisualizer(snapshot([]))
        assert "empty-ring" in visualizer.pretty()
        assert "empty-ring" in visualizer.compact()
        assert "empty-ring" in visualizer.summary()

    def test_detection_never_raises_on_corrupt_input(self) -> None:
        # A status surface must be able to display a broken ring.
        corrupt = RingVisualizer(
            snapshot([("node-a", 0, 90), ("node-a", 0, 10)]), hash_space_size=100
        )
        assert len(corrupt.validate()) == 2
        assert corrupt.pretty()
        assert corrupt.summary()


class TestStatistics:
    def test_evenly_spaced_ring(self) -> None:
        stats = RingVisualizer(
            snapshot([("node-a", i, i * 250) for i in range(4)]), hash_space_size=1000
        ).statistics()
        assert stats.ring_size == 4
        assert stats.average_gap == 250
        assert stats.largest_gap == 250
        assert stats.smallest_gap == 250
        assert stats.lowest_position == 0
        assert stats.highest_position == 750

    def test_wrap_gap_is_included(self) -> None:
        # Positions 10 and 20 in a 100-wide space: the wrap arc is 90.
        stats = RingVisualizer(
            snapshot([("node-a", 0, 10), ("node-b", 0, 20)]), hash_space_size=100
        ).statistics()
        assert stats.largest_gap == 90
        assert stats.smallest_gap == 10
        assert stats.average_gap == 50

    def test_single_position_owns_the_whole_ring(self) -> None:
        stats = RingVisualizer(snapshot([("node-a", 0, 5)]), hash_space_size=100).statistics()
        assert stats.largest_gap == 100
        assert stats.smallest_gap == 100

    def test_ring_size_counts_distinct_positions(self) -> None:
        stats = RingVisualizer(
            snapshot([("node-a", 0, 10), ("node-b", 0, 10), ("node-c", 0, 50)]),
            hash_space_size=100,
        ).statistics()
        assert stats.virtual_nodes == 3
        assert stats.ring_size == 2  # Two replicas collide on position 10.
        assert stats.smallest_gap == 40

    def test_empty_ring_statistics_are_zero(self) -> None:
        stats = RingVisualizer(snapshot([])).statistics()
        assert stats.ring_size == 0
        assert stats.average_gap == 0
        assert stats.largest_gap == 0
        assert stats.lowest_position is None

    def test_statistics_reflect_the_snapshot_metadata(self) -> None:
        stats = RingVisualizer(real_snapshot()).statistics()
        assert stats.physical_nodes == 2
        assert stats.virtual_nodes == 6
        assert stats.virtual_nodes_per_node == 3


class TestRendering:
    def test_pretty_matches_the_documented_shape(self) -> None:
        output = RingVisualizer(snapshot([("node-a", 17, 250)]), hash_space_size=1000).pretty()
        assert output.startswith("=" * 49)
        assert output.endswith("=" * 49 + "\n")
        assert "Consistent Hash Ring" in output
        assert "    ↓" in output
        assert "node-a (vn-17)" in output

    def test_positions_are_scaled_to_eight_digits(self) -> None:
        output = RingVisualizer(snapshot([("node-a", 0, 250)]), hash_space_size=1000).pretty()
        assert "25000000" in output

    def test_scaling_preserves_order(self) -> None:
        entries = [("node-a", i, i * 97) for i in range(10)]
        lines = RingVisualizer(snapshot(entries), hash_space_size=1000).compact().splitlines()[1:]
        labels = [line.split()[0] for line in lines]
        assert labels == sorted(labels)

    def test_pretty_elides_beyond_max_entries(self) -> None:
        entries = [("node-a", i, i * 10) for i in range(20)]
        output = RingVisualizer(snapshot(entries), hash_space_size=1000).pretty(max_entries=3)
        assert "..." in output
        assert "(17 more virtual nodes)" in output
        assert "vn-3)" not in output

    def test_pretty_without_elision_shows_everything(self) -> None:
        entries = [("node-a", i, i * 10) for i in range(20)]
        output = RingVisualizer(snapshot(entries), hash_space_size=1000).pretty(max_entries=100)
        assert "more virtual nodes" not in output
        assert "vn-19)" in output

    @pytest.mark.parametrize("max_entries", [0, -1])
    def test_pretty_rejects_non_positive_max_entries(self, max_entries: int) -> None:
        with pytest.raises(ValueError, match="max_entries"):
            RingVisualizer(real_snapshot()).pretty(max_entries=max_entries)

    def test_compact_lists_every_virtual_node(self) -> None:
        output = RingVisualizer(real_snapshot()).compact()
        assert len(output.splitlines()) == 1 + 6  # header + one line per replica

    def test_compact_pads_indices_for_alignment(self) -> None:
        entries = [("node-a", 1, 10), ("node-a", 100, 20)]
        output = RingVisualizer(snapshot(entries), hash_space_size=1000).compact()
        assert "vn-001" in output
        assert "vn-100" in output

    def test_summary_reports_every_required_field(self) -> None:
        output = RingVisualizer(real_snapshot()).summary()
        for field in (
            "Physical nodes",
            "Virtual nodes",
            "Virtual nodes per node",
            "Ring size",
            "Hash range",
            "Average spacing",
            "Largest gap",
            "Smallest gap",
        ):
            assert field in output

    def test_repr_reports_shape(self) -> None:
        assert "virtual_nodes=6" in repr(RingVisualizer(real_snapshot()))


class TestDeterminism:
    def test_repeated_rendering_is_identical(self) -> None:
        visualizer = RingVisualizer(real_snapshot())
        assert visualizer.pretty() == visualizer.pretty()
        assert visualizer.compact() == visualizer.compact()
        assert visualizer.summary() == visualizer.summary()

    def test_equal_snapshots_render_identically(self) -> None:
        first = RingVisualizer(real_snapshot())
        second = RingVisualizer(real_snapshot())
        assert first.pretty() == second.pretty()
        assert first.summary() == second.summary()


class TestGoldenFiles:
    @pytest.mark.parametrize(
        ("name", "render"),
        [
            ("ring_pretty.txt", lambda v: v.pretty(max_entries=4)),
            ("ring_compact.txt", lambda v: v.compact()),
            ("ring_summary.txt", lambda v: v.summary()),
        ],
    )
    def test_real_ring_rendering_matches_golden(
        self, name: str, render: Callable[[RingVisualizer], str]
    ) -> None:
        visualizer = RingVisualizer(real_snapshot())
        expected = (GOLDEN_DIR / name).read_text(encoding="utf-8")
        assert render(visualizer) == expected

    def test_empty_ring_rendering_matches_golden(self) -> None:
        visualizer = RingVisualizer(ConsistentHashRing().snapshot())
        expected = (GOLDEN_DIR / "ring_empty.txt").read_text(encoding="utf-8")
        assert visualizer.pretty() == expected
