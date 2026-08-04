"""Enforcement of the membership/ownership separation.

The rule, which holds for every milestone from here on:

    Redis persists **physical node membership only**. Never a
    ``RingSnapshot``, never virtual nodes, never a domain-to-node
    assignment. Each node reconstructs an identical ring locally from
    (physical node IDs, configured virtual-node count, deterministic hash
    function), and every ownership decision is computed locally.

These tests exist so the rule is checked rather than merely documented — a
future milestone that starts persisting derived ring state fails here.
"""

import ast
import pathlib

import pytest
from redis.asyncio import Redis

import crawler.infrastructure.persistence as persistence_package
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, Sha256HashFunction
from crawler.infrastructure.persistence import (
    RING_NODES_KEY,
    RedisConnectionProvider,
    RedisOwnershipRepository,
    RetryPolicy,
)

#: Identifiers that must never appear in the persistence layer: each names
#: derived ring state that is recomputed locally, not stored.
FORBIDDEN_IN_PERSISTENCE = ("RingSnapshot", "VirtualNode", "virtual_nodes")

NODE_COUNT = 6
DOMAINS = tuple(DomainName(f"site{index:04d}.example") for index in range(500))


def persistence_sources() -> list[pathlib.Path]:
    """Return every source file in the persistence package, recursively.

    ``rglob`` rather than ``glob`` so a future subpackage cannot slip past
    the guard below.
    """
    package_dir = pathlib.Path(persistence_package.__file__).parent
    return sorted(package_dir.rglob("*.py"))


def _docstring_nodes(tree: ast.Module) -> set[int]:
    """Return the ids of Constant nodes that are docstrings."""
    docstrings: set[int] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        first = node.body[0] if node.body else None
        if (
            isinstance(first, ast.Expr)
            and isinstance(first.value, ast.Constant)
            and isinstance(first.value.value, str)
        ):
            docstrings.add(id(first.value))
    return docstrings


def code_tokens(source: str) -> set[str]:
    """Return identifiers and string literals actually used by ``source``.

    Docstrings and comments are excluded: naming a forbidden type in prose
    to say it is *not* persisted must not trip the guard, while an import,
    an attribute access, or a key literal still must.
    """
    tree = ast.parse(source)
    docstrings = _docstring_nodes(tree)
    tokens: set[str] = set()
    for node in ast.walk(tree):
        match node:
            case ast.Name():
                tokens.add(node.id)
            case ast.Attribute():
                tokens.add(node.attr)
            case ast.alias():
                tokens.add(node.name)
                if node.asname:
                    tokens.add(node.asname)
            case ast.ImportFrom() if node.module:
                tokens.add(node.module)
            case ast.ClassDef() | ast.FunctionDef() | ast.AsyncFunctionDef():
                tokens.add(node.name)
            case ast.keyword() if node.arg:
                tokens.add(node.arg)
            case ast.arg():
                tokens.add(node.arg)
            case ast.Constant() if isinstance(node.value, str) and id(node) not in docstrings:
                tokens.add(node.value)
    return tokens


@pytest.fixture
def membership(
    redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
) -> RedisOwnershipRepository:
    return RedisOwnershipRepository(redis_provider, retry_policy)


class TestPersistenceLayerStoresNoDerivedRingState:
    """Static guard: the adapter code must not even mention derived state."""

    def test_the_guard_actually_scans_the_package(self) -> None:
        # Without this, a moved or renamed package would make every scan
        # below pass vacuously.
        names = {path.name for path in persistence_sources()}
        assert "ring_repository.py" in names
        assert "serialization.py" in names
        assert len(names) >= 8

    @pytest.mark.parametrize("forbidden", FORBIDDEN_IN_PERSISTENCE)
    def test_persistence_sources_never_reference_derived_ring_state(self, forbidden: str) -> None:
        offenders = [
            path.name
            for path in persistence_sources()
            if any(forbidden in token for token in code_tokens(path.read_text(encoding="utf-8")))
        ]
        assert offenders == [], (
            f"{forbidden!r} is referenced in {offenders}: the persistence layer "
            "must store physical node membership only, never derived ring state"
        )

    def test_the_guard_catches_a_real_violation(self) -> None:
        # Proves the AST guard has teeth: prose is ignored, code is not.
        prose_only = '"""We never persist a RingSnapshot here."""\nx = 1\n'
        an_import = "from crawler.core.models import RingSnapshot\n"
        a_key_literal = 'KEY = "ring:virtual_nodes"\n'
        assert not any("RingSnapshot" in t for t in code_tokens(prose_only))
        assert any("RingSnapshot" in t for t in code_tokens(an_import))
        assert any("virtual_nodes" in t for t in code_tokens(a_key_literal))

    def test_no_serializer_exists_for_derived_ring_state(self) -> None:
        exported = set(persistence_package.__all__)
        assert not {name for name in exported if "Snapshot" in name or "Virtual" in name}


class TestOnlyPhysicalNodeIdsAreStored:
    async def test_stored_members_are_exactly_the_node_ids(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        node_ids = [NodeID(f"node-{index:02d}") for index in range(NODE_COUNT)]
        for node_id in node_ids:
            await membership.add_node(node_id)
        stored = await redis_client.smembers(RING_NODES_KEY)
        assert stored == {node_id.value for node_id in node_ids}

    async def test_stored_members_are_plain_strings_not_documents(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        # A serialised VirtualNode or RingSnapshot would show up as JSON.
        await membership.add_node(NodeID("node-00"))
        for member in await redis_client.smembers(RING_NODES_KEY):
            assert member == "node-00"
            assert not member.startswith(("{", "["))

    async def test_membership_key_is_a_set_not_an_opaque_blob(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        await membership.add_node(NodeID("node-00"))
        assert await redis_client.type(RING_NODES_KEY) == "set"

    async def test_stored_size_tracks_physical_nodes_not_virtual_nodes(
        self,
        redis_provider: RedisConnectionProvider,
        retry_policy: RetryPolicy,
        redis_client: Redis,
    ) -> None:
        # The ring holds 6 x 128 = 768 virtual nodes; Redis holds 6 entries.
        ring = ConsistentHashRing(virtual_nodes_per_node=128)
        repository = RedisOwnershipRepository(redis_provider, retry_policy)
        for index in range(NODE_COUNT):
            node_id = NodeID(f"node-{index:02d}")
            ring.add_node(node_id)
            await repository.add_node(node_id)
        assert len(ring.virtual_nodes()) == NODE_COUNT * 128
        assert await redis_client.scard(RING_NODES_KEY) == NODE_COUNT

    async def test_membership_is_the_only_ring_key(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        for index in range(NODE_COUNT):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        await membership.remove_node(NodeID("node-00"))
        await membership.replace_nodes([NodeID("node-09")])
        assert sorted(await redis_client.keys("*")) == [RING_NODES_KEY]


class TestLocalReconstruction:
    """Membership plus local configuration must fully determine the ring."""

    def build(self, node_ids: tuple[NodeID, ...], virtual_nodes: int) -> ConsistentHashRing:
        ring = ConsistentHashRing(
            virtual_nodes_per_node=virtual_nodes, hash_function=Sha256HashFunction()
        )
        for node_id in node_ids:
            ring.add_node(node_id)
        return ring

    async def test_two_nodes_loading_membership_agree_on_every_owner(
        self, membership: RedisOwnershipRepository
    ) -> None:
        for index in range(NODE_COUNT):
            await membership.add_node(NodeID(f"node-{index:02d}"))

        # Two independent "nodes" each load membership and rebuild locally.
        first_view = tuple(await membership.list_nodes())
        second_view = tuple(await membership.list_nodes())
        first = self.build(first_view, 128)
        second = self.build(tuple(reversed(second_view)), 128)

        assert [first.get_owner(d) for d in DOMAINS] == [second.get_owner(d) for d in DOMAINS]

    async def test_membership_alone_determines_the_ring_layout(
        self, membership: RedisOwnershipRepository
    ) -> None:
        for index in range(NODE_COUNT):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        loaded = tuple(await membership.list_nodes())
        # Byte-identical virtual node placement, reconstructed from node IDs
        # and configuration alone — nothing about placement was stored.
        assert self.build(loaded, 128).virtual_nodes() == self.build(loaded, 128).virtual_nodes()

    async def test_reconstruction_needs_the_configured_virtual_node_count(
        self, membership: RedisOwnershipRepository
    ) -> None:
        # The count is deployment configuration, deliberately not stored.
        # Differing counts produce different rings, which is precisely why it
        # must be held uniform across a deployment.
        for index in range(NODE_COUNT):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        loaded = tuple(await membership.list_nodes())
        assert self.build(loaded, 128).virtual_nodes() != self.build(loaded, 64).virtual_nodes()

    async def test_ownership_is_computed_without_reading_redis(
        self, membership: RedisOwnershipRepository, redis_provider: RedisConnectionProvider
    ) -> None:
        for index in range(NODE_COUNT):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        ring = self.build(tuple(await membership.list_nodes()), 128)

        # Close the store, then resolve: ownership must still answer, because
        # it is local arithmetic over already-loaded membership.
        await redis_provider.aclose()
        owners = {ring.get_owner(domain) for domain in DOMAINS}
        assert len(owners) == NODE_COUNT
