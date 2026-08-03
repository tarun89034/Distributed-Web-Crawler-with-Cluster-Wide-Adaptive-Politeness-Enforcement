"""Tests for ownership resolution and the application-level ownership service."""

import dataclasses

import pytest

from crawler.application.services import OwnershipService
from crawler.core.exceptions import HashRingError, ValidationError
from crawler.core.interfaces import HashRing, OwnershipResolver
from crawler.core.models import RingSnapshot, VirtualNode
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver
from tests.hashing_support import make_domains, make_nodes


def build_service(node_count: int, *, virtual_nodes_per_node: int = 128) -> OwnershipService:
    ring = ConsistentHashRing(virtual_nodes_per_node=virtual_nodes_per_node)
    service = OwnershipService(ring, HashRingOwnershipResolver(ring))
    for node_id in make_nodes(node_count):
        service.register_node(node_id)
    return service


class TestProtocolConformance:
    def test_ring_satisfies_the_hash_ring_port(self) -> None:
        ring: HashRing = ConsistentHashRing()
        ring.add_node(NodeID("node-00"))
        assert ring.get_owner(DomainName("example.com")) == NodeID("node-00")
        assert ring.virtual_nodes_per_node == 128

    def test_resolver_satisfies_the_ownership_resolver_port(self) -> None:
        ring = ConsistentHashRing()
        ring.add_node(NodeID("node-00"))
        resolver: OwnershipResolver = HashRingOwnershipResolver(ring)
        assert resolver.resolve(DomainName("example.com")) == NodeID("node-00")


class TestVirtualNodeModel:
    def test_is_frozen(self) -> None:
        virtual_node = VirtualNode(node_id=NodeID("node-00"), virtual_index=0, hash_position=1)
        with pytest.raises(dataclasses.FrozenInstanceError):
            virtual_node.hash_position = 2  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        left = VirtualNode(node_id=NodeID("node-00"), virtual_index=1, hash_position=9)
        right = VirtualNode(node_id=NodeID("node-00"), virtual_index=1, hash_position=9)
        assert left == right

    @pytest.mark.parametrize(
        ("virtual_index", "hash_position"),
        [(-1, 0), (0, -1)],
    )
    def test_rejects_negative_components(self, virtual_index: int, hash_position: int) -> None:
        with pytest.raises(ValidationError):
            VirtualNode(
                node_id=NodeID("node-00"),
                virtual_index=virtual_index,
                hash_position=hash_position,
            )


class TestResolver:
    def test_resolve_matches_the_ring(self) -> None:
        ring = ConsistentHashRing()
        for node_id in make_nodes(4):
            ring.add_node(node_id)
        resolver = HashRingOwnershipResolver(ring)
        for domain in make_domains(200):
            assert resolver.resolve(domain) == ring.get_owner(domain)

    def test_is_owned_by_agrees_with_resolve(self) -> None:
        ring = ConsistentHashRing()
        for node_id in make_nodes(4):
            ring.add_node(node_id)
        resolver = HashRingOwnershipResolver(ring)
        domain = DomainName("example.com")
        owner = resolver.resolve(domain)
        assert resolver.is_owned_by(domain, owner)
        other = next(n for n in make_nodes(4) if n != owner)
        assert not resolver.is_owned_by(domain, other)

    def test_filter_owned_partitions_domains_exactly_once(self) -> None:
        ring = ConsistentHashRing()
        nodes = make_nodes(4)
        for node_id in nodes:
            ring.add_node(node_id)
        resolver = HashRingOwnershipResolver(ring)
        domains = make_domains(1000)

        partitions = {node_id: set(resolver.filter_owned(node_id, domains)) for node_id in nodes}
        # Every domain belongs to exactly one node: union covers, pairwise disjoint.
        assert set().union(*partitions.values()) == set(domains)
        assert sum(len(part) for part in partitions.values()) == len(domains)

    def test_filter_owned_preserves_input_order(self) -> None:
        ring = ConsistentHashRing()
        for node_id in make_nodes(3):
            ring.add_node(node_id)
        resolver = HashRingOwnershipResolver(ring)
        domains = make_domains(300)
        owner = resolver.resolve(domains[0])
        owned = resolver.filter_owned(owner, domains)
        assert list(owned) == [d for d in domains if resolver.resolve(d) == owner]

    def test_resolver_tracks_live_ring_changes(self) -> None:
        ring = ConsistentHashRing()
        ring.add_node(NodeID("node-00"))
        resolver = HashRingOwnershipResolver(ring)
        domain = DomainName("example.com")
        assert resolver.resolve(domain) == NodeID("node-00")
        ring.clear()
        ring.add_node(NodeID("node-01"))
        assert resolver.resolve(domain) == NodeID("node-01")

    def test_resolve_on_empty_ring_raises(self) -> None:
        resolver = HashRingOwnershipResolver(ConsistentHashRing())
        with pytest.raises(HashRingError):
            resolver.resolve(DomainName("example.com"))


class TestOwnershipService:
    def test_register_node_adds_to_the_ring(self) -> None:
        service = build_service(0)
        service.register_node(NodeID("node-00"))
        assert service.ring_snapshot().nodes == (NodeID("node-00"),)

    def test_register_node_is_idempotent(self) -> None:
        service = build_service(0, virtual_nodes_per_node=8)
        service.register_node(NodeID("node-00"))
        service.register_node(NodeID("node-00"))
        snapshot = service.ring_snapshot()
        assert snapshot.nodes == (NodeID("node-00"),)
        assert len(snapshot.virtual_nodes) == 8

    def test_unregister_node_removes_from_the_ring(self) -> None:
        service = build_service(3)
        service.unregister_node(NodeID("node-01"))
        assert service.ring_snapshot().nodes == (NodeID("node-00"), NodeID("node-02"))

    def test_unregister_absent_node_is_idempotent(self) -> None:
        service = build_service(2)
        service.unregister_node(NodeID("node-99"))
        assert service.ring_snapshot().nodes == make_nodes(2)

    def test_owner_for_returns_a_registered_node(self) -> None:
        service = build_service(4)
        nodes = set(make_nodes(4))
        for domain in make_domains(500):
            assert service.owner_for(domain) in nodes

    def test_owner_for_without_nodes_raises(self) -> None:
        service = build_service(0)
        with pytest.raises(HashRingError):
            service.owner_for(DomainName("example.com"))

    def test_owned_domains_returns_only_that_nodes_domains(self) -> None:
        service = build_service(4)
        domains = make_domains(1000)
        node_id = NodeID("node-02")
        owned = service.owned_domains(node_id, domains)
        assert all(service.owner_for(domain) == node_id for domain in owned)
        assert len(owned) > 0

    def test_owned_domains_across_nodes_covers_every_domain(self) -> None:
        service = build_service(4)
        domains = make_domains(1000)
        total = sum(len(service.owned_domains(node_id, domains)) for node_id in make_nodes(4))
        assert total == len(domains)

    def test_ownership_shifts_when_membership_changes(self) -> None:
        service = build_service(3)
        domains = make_domains(1000)
        before = {domain: service.owner_for(domain) for domain in domains}
        service.register_node(NodeID("node-03"))
        after = {domain: service.owner_for(domain) for domain in domains}
        assert before != after
        # Only the new node may gain domains.
        for domain in domains:
            if before[domain] != after[domain]:
                assert after[domain] == NodeID("node-03")

    def test_ring_snapshot_is_immutable_and_detached(self) -> None:
        service = build_service(2, virtual_nodes_per_node=8)
        snapshot = service.ring_snapshot()
        assert isinstance(snapshot, RingSnapshot)
        with pytest.raises(dataclasses.FrozenInstanceError):
            snapshot.virtual_nodes_per_node = 1  # type: ignore[misc]
        service.register_node(NodeID("node-09"))
        assert snapshot.nodes == make_nodes(2)

    def test_ring_snapshot_reports_configuration(self) -> None:
        service = build_service(3, virtual_nodes_per_node=16)
        snapshot = service.ring_snapshot()
        assert snapshot.virtual_nodes_per_node == 16
        assert len(snapshot.virtual_nodes) == 48
