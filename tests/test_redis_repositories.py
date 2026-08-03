"""Integration tests for the Redis coordination adapters.

Every test here runs against a real Redis implementation — an external
server, a container, or fakeredis — never a mock. See ``tests/conftest.py``
for backend selection.
"""

import asyncio
from datetime import UTC, datetime

import pytest
from redis.asyncio import Redis

from crawler.core.exceptions import PersistenceError
from crawler.core.interfaces import HeartbeatRepository, RateRepository, RingMembershipRepository
from crawler.core.models import Heartbeat, RateState
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing
from crawler.infrastructure.persistence import (
    RING_NODES_KEY,
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RedisOwnershipRepository,
    RedisRateRepository,
    RetryPolicy,
    domain_rate_key,
    heartbeat_key,
)

NOW = datetime(2026, 8, 3, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def heartbeats(
    redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
) -> RedisHeartbeatRepository:
    return RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=30.0)


@pytest.fixture
def membership(
    redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
) -> RedisOwnershipRepository:
    return RedisOwnershipRepository(redis_provider, retry_policy)


@pytest.fixture
def rates(
    redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
) -> RedisRateRepository:
    return RedisRateRepository(redis_provider, retry_policy)


def a_heartbeat(node: str = "node-00", sequence: int = 1) -> Heartbeat:
    return Heartbeat(node_id=NodeID(node), sequence=sequence, sent_at=NOW)


class TestPortConformance:
    def test_adapters_satisfy_their_ports(
        self,
        heartbeats: RedisHeartbeatRepository,
        membership: RedisOwnershipRepository,
        rates: RedisRateRepository,
    ) -> None:
        # Structural typing: application code sees only these protocols.
        _hb: HeartbeatRepository = heartbeats
        _ring: RingMembershipRepository = membership
        _rate: RateRepository = rates
        assert (_hb, _ring, _rate) is not None


class TestHeartbeatLifecycle:
    async def test_publish_then_load_returns_the_heartbeat(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        original = a_heartbeat(sequence=7)
        await heartbeats.publish_heartbeat(original)
        assert await heartbeats.load_heartbeat(NodeID("node-00")) == original

    async def test_load_of_unknown_node_returns_none(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        assert await heartbeats.load_heartbeat(NodeID("node-99")) is None

    async def test_publishing_again_replaces_the_previous_entry(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        await heartbeats.publish_heartbeat(a_heartbeat(sequence=1))
        await heartbeats.publish_heartbeat(a_heartbeat(sequence=2))
        loaded = await heartbeats.load_heartbeat(NodeID("node-00"))
        assert loaded is not None
        assert loaded.sequence == 2

    async def test_delete_removes_the_entry(self, heartbeats: RedisHeartbeatRepository) -> None:
        await heartbeats.publish_heartbeat(a_heartbeat())
        await heartbeats.delete_heartbeat(NodeID("node-00"))
        assert await heartbeats.load_heartbeat(NodeID("node-00")) is None

    async def test_delete_of_absent_node_is_idempotent(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        await heartbeats.delete_heartbeat(NodeID("node-99"))
        await heartbeats.delete_heartbeat(NodeID("node-99"))

    async def test_latest_for_all_returns_every_node(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        for index in range(5):
            await heartbeats.publish_heartbeat(a_heartbeat(f"node-{index:02d}", sequence=index))
        found = await heartbeats.latest_for_all()
        assert {hb.node_id.value for hb in found} == {f"node-{i:02d}" for i in range(5)}

    async def test_latest_for_all_on_empty_store_returns_nothing(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        assert await heartbeats.latest_for_all() == ()

    async def test_latest_for_all_scans_past_one_batch(
        self, heartbeats: RedisHeartbeatRepository
    ) -> None:
        # More keys than the SCAN batch size, so the cursor must loop.
        for index in range(300):
            await heartbeats.publish_heartbeat(a_heartbeat(f"node-{index:04d}"))
        assert len(await heartbeats.latest_for_all()) == 300

    async def test_latest_for_all_ignores_unrelated_keys(
        self, heartbeats: RedisHeartbeatRepository, redis_client: Redis
    ) -> None:
        await heartbeats.publish_heartbeat(a_heartbeat())
        await redis_client.set("domain_rate:example.com", "{}")
        await redis_client.sadd(RING_NODES_KEY, "node-00")
        assert len(await heartbeats.latest_for_all()) == 1


class TestHeartbeatTtl:
    async def test_published_entry_carries_a_ttl(
        self,
        redis_provider: RedisConnectionProvider,
        retry_policy: RetryPolicy,
        redis_client: Redis,
    ) -> None:
        repository = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=30.0)
        await repository.publish_heartbeat(a_heartbeat())
        remaining_ms = await redis_client.pttl(heartbeat_key(NodeID("node-00")))
        # -1 means "no expiry", -2 means "missing"; both are failures here.
        assert 0 < remaining_ms <= 30_000

    async def test_ttl_is_configurable(
        self,
        redis_provider: RedisConnectionProvider,
        retry_policy: RetryPolicy,
        redis_client: Redis,
    ) -> None:
        repository = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=5.0)
        await repository.publish_heartbeat(a_heartbeat())
        remaining_ms = await redis_client.pttl(heartbeat_key(NodeID("node-00")))
        assert 0 < remaining_ms <= 5_000

    async def test_entry_disappears_once_the_ttl_lapses(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # A short-lived entry proves expiry actually removes it — this is how
        # a stopped node vanishes without anyone reaping it.
        repository = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=0.15)
        await repository.publish_heartbeat(a_heartbeat())
        assert await repository.load_heartbeat(NodeID("node-00")) is not None
        await asyncio.sleep(0.35)
        assert await repository.load_heartbeat(NodeID("node-00")) is None

    async def test_expired_entries_drop_out_of_latest_for_all(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        short = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=0.15)
        long = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=30.0)
        await short.publish_heartbeat(a_heartbeat("node-short"))
        await long.publish_heartbeat(a_heartbeat("node-long"))
        await asyncio.sleep(0.35)
        surviving = await long.latest_for_all()
        assert [hb.node_id.value for hb in surviving] == ["node-long"]

    async def test_republishing_extends_the_ttl(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        repository = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=0.3)
        await repository.publish_heartbeat(a_heartbeat(sequence=1))
        await asyncio.sleep(0.15)
        await repository.publish_heartbeat(a_heartbeat(sequence=2))
        await asyncio.sleep(0.2)
        # Without the second publish, the entry would have expired by now.
        loaded = await repository.load_heartbeat(NodeID("node-00"))
        assert loaded is not None
        assert loaded.sequence == 2

    def test_non_positive_ttl_is_rejected(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        with pytest.raises(ValueError, match="ttl_seconds"):
            RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=0)


class TestHeartbeatCorruption:
    async def test_corrupt_payload_raises_persistence_error(
        self, heartbeats: RedisHeartbeatRepository, redis_client: Redis
    ) -> None:
        await redis_client.set(heartbeat_key(NodeID("node-00")), "not json")
        with pytest.raises(PersistenceError):
            await heartbeats.load_heartbeat(NodeID("node-00"))


class TestRingPersistence:
    async def test_added_nodes_are_listed(self, membership: RedisOwnershipRepository) -> None:
        for index in range(3):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        assert await membership.list_nodes() == (
            NodeID("node-00"),
            NodeID("node-01"),
            NodeID("node-02"),
        )

    async def test_empty_membership_lists_nothing(
        self, membership: RedisOwnershipRepository
    ) -> None:
        assert await membership.list_nodes() == ()

    async def test_add_is_idempotent(self, membership: RedisOwnershipRepository) -> None:
        await membership.add_node(NodeID("node-00"))
        await membership.add_node(NodeID("node-00"))
        assert await membership.list_nodes() == (NodeID("node-00"),)

    async def test_remove_drops_the_node(self, membership: RedisOwnershipRepository) -> None:
        await membership.add_node(NodeID("node-00"))
        await membership.add_node(NodeID("node-01"))
        await membership.remove_node(NodeID("node-00"))
        assert await membership.list_nodes() == (NodeID("node-01"),)

    async def test_remove_of_absent_node_is_idempotent(
        self, membership: RedisOwnershipRepository
    ) -> None:
        await membership.remove_node(NodeID("node-99"))
        assert await membership.list_nodes() == ()

    async def test_listing_is_ordered_regardless_of_insertion_order(
        self, membership: RedisOwnershipRepository
    ) -> None:
        for node in ("node-09", "node-01", "node-05"):
            await membership.add_node(NodeID(node))
        assert [n.value for n in await membership.list_nodes()] == [
            "node-01",
            "node-05",
            "node-09",
        ]

    async def test_replace_swaps_the_whole_membership(
        self, membership: RedisOwnershipRepository
    ) -> None:
        await membership.add_node(NodeID("node-00"))
        await membership.replace_nodes([NodeID("node-07"), NodeID("node-08")])
        assert await membership.list_nodes() == (NodeID("node-07"), NodeID("node-08"))

    async def test_replace_with_nothing_empties_membership(
        self, membership: RedisOwnershipRepository
    ) -> None:
        await membership.add_node(NodeID("node-00"))
        await membership.replace_nodes([])
        assert await membership.list_nodes() == ()

    async def test_membership_uses_the_prd_key(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        await membership.add_node(NodeID("node-00"))
        assert await redis_client.smembers(RING_NODES_KEY) == {"node-00"}

    async def test_stored_membership_rebuilds_an_identical_ring(
        self, membership: RedisOwnershipRepository
    ) -> None:
        # The point of persisting membership: two nodes that load it build
        # the same ring and therefore agree on every owner, with no
        # assignment table and no Redis lookup during resolution.
        for index in range(5):
            await membership.add_node(NodeID(f"node-{index:02d}"))
        loaded = await membership.list_nodes()

        first = ConsistentHashRing()
        second = ConsistentHashRing()
        for node_id in loaded:
            first.add_node(node_id)
        for node_id in reversed(loaded):
            second.add_node(node_id)

        domains = [DomainName(f"site{i:04d}.example") for i in range(500)]
        assert [first.get_owner(d) for d in domains] == [second.get_owner(d) for d in domains]

    async def test_no_ownership_records_are_written(
        self, membership: RedisOwnershipRepository, redis_client: Redis
    ) -> None:
        # Ownership is computed, never stored: membership is the only key.
        await membership.add_node(NodeID("node-00"))
        assert sorted(await redis_client.keys("*")) == [RING_NODES_KEY]


class TestRatePersistence:
    async def test_saved_state_loads_back(self, rates: RedisRateRepository) -> None:
        state = RateState(domain=DomainName("example.com"), tokens=2.5, last_refill_at=NOW)
        await rates.save(state)
        assert await rates.load(DomainName("example.com")) == state

    async def test_load_of_unknown_domain_returns_none(self, rates: RedisRateRepository) -> None:
        assert await rates.load(DomainName("unknown.example")) is None

    async def test_save_replaces_previous_state(self, rates: RedisRateRepository) -> None:
        domain = DomainName("example.com")
        await rates.save(RateState(domain=domain, tokens=1.0, last_refill_at=NOW))
        await rates.save(RateState(domain=domain, tokens=9.0, last_refill_at=NOW))
        loaded = await rates.load(domain)
        assert loaded is not None
        assert loaded.tokens == 9.0

    async def test_delete_removes_state(self, rates: RedisRateRepository) -> None:
        domain = DomainName("example.com")
        await rates.save(RateState(domain=domain, tokens=1.0, last_refill_at=NOW))
        await rates.delete(domain)
        assert await rates.load(domain) is None

    async def test_delete_of_absent_domain_is_idempotent(self, rates: RedisRateRepository) -> None:
        await rates.delete(DomainName("unknown.example"))

    async def test_states_are_isolated_per_domain(self, rates: RedisRateRepository) -> None:
        await rates.save(RateState(domain=DomainName("a.example"), tokens=1.0, last_refill_at=NOW))
        await rates.save(RateState(domain=DomainName("b.example"), tokens=2.0, last_refill_at=NOW))
        first = await rates.load(DomainName("a.example"))
        second = await rates.load(DomainName("b.example"))
        assert first is not None
        assert second is not None
        assert (first.tokens, second.tokens) == (1.0, 2.0)

    async def test_rate_state_uses_the_prd_key(
        self, rates: RedisRateRepository, redis_client: Redis
    ) -> None:
        domain = DomainName("example.com")
        await rates.save(RateState(domain=domain, tokens=1.0, last_refill_at=NOW))
        assert await redis_client.exists(domain_rate_key(domain)) == 1

    async def test_rate_state_does_not_expire(
        self, rates: RedisRateRepository, redis_client: Redis
    ) -> None:
        # Expiring a bucket would silently restore a full burst allowance.
        domain = DomainName("example.com")
        await rates.save(RateState(domain=domain, tokens=1.0, last_refill_at=NOW))
        assert await redis_client.ttl(domain_rate_key(domain)) == -1

    async def test_corrupt_payload_raises_persistence_error(
        self, rates: RedisRateRepository, redis_client: Redis
    ) -> None:
        await redis_client.set(domain_rate_key(DomainName("example.com")), "{}")
        with pytest.raises(PersistenceError):
            await rates.load(DomainName("example.com"))


class TestNoFrontierOrBloomKeys:
    async def test_only_prd_keys_are_written(
        self,
        heartbeats: RedisHeartbeatRepository,
        membership: RedisOwnershipRepository,
        rates: RedisRateRepository,
        redis_client: Redis,
    ) -> None:
        await heartbeats.publish_heartbeat(a_heartbeat())
        await membership.add_node(NodeID("node-00"))
        await rates.save(
            RateState(domain=DomainName("example.com"), tokens=1.0, last_refill_at=NOW)
        )
        assert sorted(await redis_client.keys("*")) == [
            "domain_rate:example.com",
            "heartbeat:node-00",
            "ring:nodes",
        ]
