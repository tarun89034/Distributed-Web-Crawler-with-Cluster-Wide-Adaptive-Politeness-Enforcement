"""Tests for the consistent hash ring.

Statistical assertions use a fixed seed and fixed node names, so every bound
below is reproducible rather than probabilistic.
"""

import hashlib
import os
import subprocess
import sys
import textwrap
from collections import Counter

import pytest

from crawler.core.exceptions import CrawlerError, HashRingError
from crawler.core.models import VirtualNode
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import (
    DEFAULT_VIRTUAL_NODES_PER_NODE,
    ConsistentHashRing,
)
from tests.hashing_support import (
    ConstantHashFunction,
    ScriptedHashFunction,
    make_domains,
    make_nodes,
)


def ownership(
    ring: ConsistentHashRing, domains: tuple[DomainName, ...]
) -> dict[DomainName, NodeID]:
    return {domain: ring.get_owner(domain) for domain in domains}


class TestConstruction:
    def test_default_virtual_node_count_is_128(self) -> None:
        assert DEFAULT_VIRTUAL_NODES_PER_NODE == 128
        assert ConsistentHashRing().virtual_nodes_per_node == 128

    def test_virtual_node_count_is_configurable(self) -> None:
        assert ConsistentHashRing(virtual_nodes_per_node=16).virtual_nodes_per_node == 16

    @pytest.mark.parametrize("count", [0, -1])
    def test_rejects_non_positive_virtual_node_count(self, count: int) -> None:
        with pytest.raises(HashRingError, match="virtual_nodes_per_node"):
            ConsistentHashRing(virtual_nodes_per_node=count)

    def test_ring_error_is_a_crawler_error(self) -> None:
        with pytest.raises(CrawlerError):
            ConsistentHashRing(virtual_nodes_per_node=0)


class TestEmptyRing:
    def test_starts_empty(self) -> None:
        ring = ConsistentHashRing()
        assert ring.size() == 0
        assert ring.nodes() == ()
        assert ring.virtual_nodes() == ()

    def test_lookup_on_empty_ring_raises(self) -> None:
        with pytest.raises(HashRingError, match="ring is empty"):
            ConsistentHashRing().get_owner(DomainName("example.com"))

    def test_contains_is_false_for_unknown_node(self) -> None:
        assert ConsistentHashRing().contains(NodeID("node-00")) is False


class TestMembership:
    def test_add_node_creates_virtual_nodes(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        ring.add_node(NodeID("node-00"))
        assert ring.size() == 1
        assert len(ring.virtual_nodes()) == 8
        assert ring.contains(NodeID("node-00"))

    def test_add_node_is_idempotent(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        ring.add_node(NodeID("node-00"))
        ring.add_node(NodeID("node-00"))
        assert ring.size() == 1
        assert len(ring.virtual_nodes()) == 8

    def test_remove_node_drops_all_its_virtual_nodes(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        ring.add_node(NodeID("node-00"))
        ring.add_node(NodeID("node-01"))
        ring.remove_node(NodeID("node-00"))
        assert ring.size() == 1
        assert len(ring.virtual_nodes()) == 8
        assert all(vn.node_id == NodeID("node-01") for vn in ring.virtual_nodes())

    def test_remove_absent_node_is_idempotent(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        ring.add_node(NodeID("node-00"))
        ring.remove_node(NodeID("node-99"))
        assert ring.size() == 1

    def test_nodes_are_ordered_by_identifier(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=4)
        for node_id in (NodeID("node-02"), NodeID("node-00"), NodeID("node-01")):
            ring.add_node(node_id)
        assert ring.nodes() == make_nodes(3)

    def test_clear_empties_the_ring(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=4)
        for node_id in make_nodes(3):
            ring.add_node(node_id)
        ring.clear()
        assert ring.size() == 0
        assert ring.nodes() == ()
        assert ring.virtual_nodes() == ()
        with pytest.raises(HashRingError):
            ring.get_owner(DomainName("example.com"))

    def test_ring_is_reusable_after_clear(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=4)
        ring.add_node(NodeID("node-00"))
        ring.clear()
        ring.add_node(NodeID("node-00"))
        assert ring.size() == 1
        assert len(ring.virtual_nodes()) == 4


class TestSingleNode:
    def test_single_node_owns_every_domain(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=16)
        only = NodeID("node-00")
        ring.add_node(only)
        assert all(ring.get_owner(domain) == only for domain in make_domains(500))

    def test_removing_the_last_node_empties_the_ring(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=16)
        ring.add_node(NodeID("node-00"))
        ring.remove_node(NodeID("node-00"))
        with pytest.raises(HashRingError):
            ring.get_owner(DomainName("example.com"))


class TestRingOrdering:
    def test_virtual_nodes_are_sorted_by_position(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=32)
        for node_id in make_nodes(4):
            ring.add_node(node_id)
        positions = [vn.hash_position for vn in ring.virtual_nodes()]
        assert positions == sorted(positions)

    def test_virtual_node_indices_cover_the_configured_range(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        node_id = NodeID("node-00")
        ring.add_node(node_id)
        indices = sorted(vn.virtual_index for vn in ring.virtual_nodes())
        assert indices == list(range(8))

    def test_insertion_order_does_not_affect_ring_layout(self) -> None:
        forward = ConsistentHashRing(virtual_nodes_per_node=16)
        for node_id in make_nodes(5):
            forward.add_node(node_id)
        reverse = ConsistentHashRing(virtual_nodes_per_node=16)
        for node_id in reversed(make_nodes(5)):
            reverse.add_node(node_id)
        assert forward.virtual_nodes() == reverse.virtual_nodes()


class TestBinarySearchAndWraparound:
    """Exact-layout tests using a scripted hash function."""

    DOMAIN = DomainName("probe.example")

    def owner_at(self, position: int) -> NodeID:
        """Resolve a domain pinned to ``position`` on a ring at 100 and 200."""
        scripted = ScriptedHashFunction(
            positions={"node-00#0": 100, "node-01#0": 200, self.DOMAIN.value: position},
        )
        ring = ConsistentHashRing(virtual_nodes_per_node=1, hash_function=scripted)
        ring.add_node(NodeID("node-00"))
        ring.add_node(NodeID("node-01"))
        return ring.get_owner(self.DOMAIN)

    def test_position_below_first_virtual_node_takes_it(self) -> None:
        assert self.owner_at(50) == NodeID("node-00")

    def test_exact_position_match_is_inclusive(self) -> None:
        assert self.owner_at(100) == NodeID("node-00")

    def test_position_between_virtual_nodes_takes_the_next_clockwise(self) -> None:
        assert self.owner_at(101) == NodeID("node-01")
        assert self.owner_at(200) == NodeID("node-01")

    def test_position_past_the_last_virtual_node_wraps_to_the_first(self) -> None:
        assert self.owner_at(201) == NodeID("node-00")
        assert self.owner_at(10**9) == NodeID("node-00")


class TestCollisions:
    """Every virtual node shares one position — the degenerate ordering case."""

    def test_total_collision_still_resolves_deterministically(self) -> None:
        rings = [
            ConsistentHashRing(virtual_nodes_per_node=4, hash_function=ConstantHashFunction())
            for _ in range(2)
        ]
        for node_id in make_nodes(3):
            rings[0].add_node(node_id)
        for node_id in reversed(make_nodes(3)):
            rings[1].add_node(node_id)
        domains = make_domains(200)
        assert ownership(rings[0], domains) == ownership(rings[1], domains)

    def test_colliding_virtual_nodes_are_all_retained(self) -> None:
        # A dict keyed on position would collapse these to one entry.
        ring = ConsistentHashRing(virtual_nodes_per_node=4, hash_function=ConstantHashFunction())
        for node_id in make_nodes(3):
            ring.add_node(node_id)
        assert len(ring.virtual_nodes()) == 12
        assert len({(vn.node_id, vn.virtual_index) for vn in ring.virtual_nodes()}) == 12

    def test_collision_tie_break_is_lowest_node_then_index(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=2, hash_function=ConstantHashFunction())
        for node_id in reversed(make_nodes(3)):
            ring.add_node(node_id)
        first = ring.virtual_nodes()[0]
        assert first.node_id == NodeID("node-00")
        assert first.virtual_index == 0
        # All domains hash to the same position, so all resolve to that entry.
        assert ring.get_owner(DomainName("example.com")) == NodeID("node-00")

    def test_removal_under_collision_promotes_the_next_entry(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=2, hash_function=ConstantHashFunction())
        for node_id in make_nodes(3):
            ring.add_node(node_id)
        assert ring.get_owner(DomainName("example.com")) == NodeID("node-00")
        ring.remove_node(NodeID("node-00"))
        assert ring.get_owner(DomainName("example.com")) == NodeID("node-01")


class TestDeterminism:
    def test_identical_construction_yields_identical_ownership(self) -> None:
        domains = make_domains(1000)
        first = ConsistentHashRing()
        second = ConsistentHashRing()
        for node_id in make_nodes(5):
            first.add_node(node_id)
            second.add_node(node_id)
        assert ownership(first, domains) == ownership(second, domains)

    def test_ownership_is_independent_of_insertion_order(self) -> None:
        domains = make_domains(1000)
        forward = ConsistentHashRing()
        backward = ConsistentHashRing()
        for node_id in make_nodes(5):
            forward.add_node(node_id)
        for node_id in reversed(make_nodes(5)):
            backward.add_node(node_id)
        assert ownership(forward, domains) == ownership(backward, domains)

    def test_repeated_lookups_are_stable(self) -> None:
        ring = ConsistentHashRing()
        for node_id in make_nodes(4):
            ring.add_node(node_id)
        domain = DomainName("example.com")
        assert len({ring.get_owner(domain) for _ in range(50)}) == 1

    def test_add_then_remove_restores_previous_ownership(self) -> None:
        domains = make_domains(1000)
        ring = ConsistentHashRing()
        for node_id in make_nodes(4):
            ring.add_node(node_id)
        before = ownership(ring, domains)
        ring.add_node(NodeID("node-99"))
        ring.remove_node(NodeID("node-99"))
        assert ownership(ring, domains) == before


class TestCrossProcessDeterminism:
    """Ownership must agree between processes, whatever the PYTHONHASHSEED.

    ``NodeID`` is a frozen dataclass, so its ``__hash__`` derives from
    Python's per-process randomised string hash. If ring order ever leaked
    from set or dict iteration, nodes would silently disagree about ownership
    in production while every single-process test still passed.
    """

    CHILD_PROGRAM = textwrap.dedent(
        """
        import hashlib
        from crawler.core.value_objects import DomainName, NodeID
        from crawler.infrastructure.hashing import ConsistentHashRing

        ring = ConsistentHashRing()
        for index in range(3):
            ring.add_node(NodeID(f"node-{index:02d}"))
        blob = "|".join(
            f"{name}={ring.get_owner(DomainName(name)).value}"
            for name in (f"site{i:05d}.example" for i in range(500))
        )
        print(hashlib.sha256(blob.encode()).hexdigest())
        """
    )

    def local_digest(self) -> str:
        ring = ConsistentHashRing()
        for index in range(3):
            ring.add_node(NodeID(f"node-{index:02d}"))
        blob = "|".join(
            f"{name}={ring.get_owner(DomainName(name)).value}"
            for name in (f"site{i:05d}.example" for i in range(500))
        )
        return hashlib.sha256(blob.encode()).hexdigest()

    @pytest.mark.parametrize("hash_seed", ["0", "1", "424242"])
    def test_ownership_survives_hash_randomisation(self, hash_seed: str) -> None:
        environment = {**os.environ, "PYTHONHASHSEED": hash_seed}
        # Fixed program text, no user input; runs in the current interpreter.
        completed = subprocess.run(
            [sys.executable, "-c", self.CHILD_PROGRAM],
            capture_output=True,
            text=True,
            env=environment,
            check=True,
        )
        assert completed.stdout.strip() == self.local_digest()


class TestDistribution:
    def test_load_is_fair_across_nodes(self) -> None:
        domains = make_domains(10_000)
        ring = ConsistentHashRing()
        nodes = make_nodes(6)
        for node_id in nodes:
            ring.add_node(node_id)
        counts = Counter(ring.get_owner(domain) for domain in domains)
        assert set(counts) == set(nodes)
        fair_share = len(domains) / len(nodes)
        for node_id in nodes:
            deviation = abs(counts[node_id] - fair_share) / fair_share
            assert deviation < 0.20, f"{node_id.value} deviates {deviation:.1%} from fair share"

    def test_virtual_nodes_improve_fairness(self) -> None:
        # The core justification for virtual nodes: one position per node
        # gives a badly skewed ring; many positions smooth it out.
        domains = make_domains(10_000)
        nodes = make_nodes(6)

        def spread(virtual_nodes_per_node: int) -> float:
            ring = ConsistentHashRing(virtual_nodes_per_node=virtual_nodes_per_node)
            for node_id in nodes:
                ring.add_node(node_id)
            counts = Counter(ring.get_owner(domain) for domain in domains)
            loads = [counts[node_id] for node_id in nodes]
            return (max(loads) - min(loads)) / (len(domains) / len(nodes))

        assert spread(128) < spread(1)
        assert spread(128) < 0.35


class TestMinimalMovement:
    """Adding or removing one node must reassign only its own share."""

    def test_adding_a_node_moves_roughly_one_over_n_domains(self) -> None:
        domains = make_domains(10_000)
        ring = ConsistentHashRing()
        for node_id in make_nodes(5):
            ring.add_node(node_id)
        before = ownership(ring, domains)
        ring.add_node(NodeID("node-05"))
        after = ownership(ring, domains)

        moved = [domain for domain in domains if before[domain] != after[domain]]
        fraction = len(moved) / len(domains)
        expected = 1 / 6
        assert 0.5 * expected < fraction < 1.6 * expected

    def test_domains_only_move_onto_the_new_node(self) -> None:
        domains = make_domains(10_000)
        ring = ConsistentHashRing()
        for node_id in make_nodes(5):
            ring.add_node(node_id)
        before = ownership(ring, domains)
        new_node = NodeID("node-05")
        ring.add_node(new_node)
        after = ownership(ring, domains)

        # No domain may move between two pre-existing nodes.
        for domain in domains:
            if before[domain] != after[domain]:
                assert after[domain] == new_node

    def test_removing_a_node_only_moves_its_own_domains(self) -> None:
        domains = make_domains(10_000)
        ring = ConsistentHashRing()
        for node_id in make_nodes(6):
            ring.add_node(node_id)
        before = ownership(ring, domains)
        departing = NodeID("node-05")
        ring.remove_node(departing)
        after = ownership(ring, domains)

        for domain in domains:
            if before[domain] != after[domain]:
                assert before[domain] == departing
            assert after[domain] != departing

    def test_removal_movement_matches_the_departing_share(self) -> None:
        domains = make_domains(10_000)
        ring = ConsistentHashRing()
        for node_id in make_nodes(6):
            ring.add_node(node_id)
        before = ownership(ring, domains)
        ring.remove_node(NodeID("node-05"))
        after = ownership(ring, domains)

        fraction = sum(before[d] != after[d] for d in domains) / len(domains)
        expected = 1 / 6
        assert 0.5 * expected < fraction < 1.6 * expected


class TestSnapshot:
    def test_snapshot_reflects_ring_state(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        for node_id in make_nodes(3):
            ring.add_node(node_id)
        snapshot = ring.snapshot()
        assert snapshot.nodes == make_nodes(3)
        assert snapshot.virtual_nodes_per_node == 8
        assert len(snapshot.virtual_nodes) == 24

    def test_snapshot_is_detached_from_later_mutation(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=8)
        ring.add_node(NodeID("node-00"))
        snapshot = ring.snapshot()
        ring.add_node(NodeID("node-01"))
        assert snapshot.nodes == (NodeID("node-00"),)
        assert len(snapshot.virtual_nodes) == 8

    def test_virtual_nodes_view_is_immutable(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=4)
        ring.add_node(NodeID("node-00"))
        assert isinstance(ring.virtual_nodes(), tuple)
        assert isinstance(ring.virtual_nodes()[0], VirtualNode)

    def test_repr_reports_ring_shape(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_node=4)
        ring.add_node(NodeID("node-00"))
        assert "nodes=1" in repr(ring)
        assert "entries=4" in repr(ring)
