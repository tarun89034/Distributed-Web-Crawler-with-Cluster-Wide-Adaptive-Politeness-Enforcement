"""Tests for the composition root's wiring of the Redis and network layers."""

from datetime import UTC, datetime

import pytest

from crawler.bootstrap import CompositionRoot, build_composition_root
from crawler.core.config import (
    ApplicationConfig,
    ConfigLoader,
    MappingConfigSource,
)
from crawler.core.exceptions import ConfigurationError
from crawler.core.interfaces import (
    ConfigurationProvider,
    EnvelopeRegistry,
    ForwardingTransport,
    HeartbeatRepository,
    RateRepository,
    RingMembershipRepository,
)
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.value_objects import URL, DomainName, EnvelopeID, NodeID
from crawler.infrastructure.network import (
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
)
from crawler.infrastructure.persistence import (
    RedisConnectionProvider,
    RedisHeartbeatRepository,
)


class StubConfigurationProvider:
    """A :class:`ConfigurationProvider` that returns a prepared config."""

    def __init__(self, config: ApplicationConfig) -> None:
        self._config = config
        self.load_calls = 0

    def load(self) -> ApplicationConfig:
        self.load_calls += 1
        return self._config


def a_root(**env: str) -> CompositionRoot:
    return build_composition_root(MappingConfigSource(env))


class TestConfigurationProviderWiring:
    def test_config_loader_satisfies_the_port(self) -> None:
        provider: ConfigurationProvider = ConfigLoader(MappingConfigSource({}))
        assert provider.load().crawler.node_id == "node-local"

    def test_a_custom_provider_replaces_environment_loading(self) -> None:
        prepared = ConfigLoader(MappingConfigSource({"CRAWLER_NODE_ID": "node-xyz"})).load()
        stub = StubConfigurationProvider(prepared)
        root = build_composition_root(provider=stub)
        assert stub.load_calls == 1
        assert root.config.crawler.node_id == "node-xyz"

    def test_provider_takes_precedence_over_source(self) -> None:
        prepared = ConfigLoader(MappingConfigSource({"CRAWLER_NODE_ID": "from-provider"})).load()
        root = build_composition_root(
            MappingConfigSource({"CRAWLER_NODE_ID": "from-source"}),
            provider=StubConfigurationProvider(prepared),
        )
        assert root.config.crawler.node_id == "from-provider"

    def test_invalid_configuration_fails_the_build(self) -> None:
        with pytest.raises(ConfigurationError):
            a_root(CRAWLER_REDIS_PORT="70000")


class TestRepositoryWiring:
    async def test_repositories_are_exposed_through_their_ports(self) -> None:
        root = a_root()
        try:
            # Annotating with the Protocol is the point: nothing above
            # infrastructure sees a Redis type.
            heartbeats: HeartbeatRepository = root.heartbeat_repository
            rates: RateRepository = root.rate_repository
            membership: RingMembershipRepository = root.ring_membership_repository
            assert (heartbeats, rates, membership) is not None
        finally:
            await root.aclose()

    async def test_repositories_are_cached(self) -> None:
        root = a_root()
        try:
            assert root.heartbeat_repository is root.heartbeat_repository
            assert root.rate_repository is root.rate_repository
            assert root.ring_membership_repository is root.ring_membership_repository
        finally:
            await root.aclose()

    async def test_every_repository_shares_one_connection_pool(self) -> None:
        root = a_root()
        try:
            provider = root.redis
            assert root.heartbeat_repository is not None
            assert root.rate_repository is not None
            assert root.redis is provider
        finally:
            await root.aclose()

    async def test_heartbeat_ttl_comes_from_configuration(self) -> None:
        root = a_root(
            CRAWLER_HEARTBEAT_INTERVAL_SECONDS="1.0",
            CRAWLER_HEARTBEAT_TTL_SECONDS="7.5",
        )
        try:
            repository = root.heartbeat_repository
            # TTL is an adapter detail, deliberately absent from the port, so
            # checking the wiring means narrowing to the concrete type.
            assert isinstance(repository, RedisHeartbeatRepository)
            assert repository.ttl_seconds == 7.5
        finally:
            await root.aclose()

    async def test_retry_policy_comes_from_configuration(self) -> None:
        root = a_root(CRAWLER_REDIS_MAX_RETRY_ATTEMPTS="5")
        try:
            assert root.retry_policy.max_attempts == 5
        finally:
            await root.aclose()


class TestLazyRedisConstruction:
    async def test_building_the_root_opens_no_pool(self) -> None:
        # `crawler check-config` must not acquire a connection pool just to
        # validate configuration.
        root = a_root()
        try:
            assert root._redis is None
        finally:
            await root.aclose()

    async def test_pool_is_created_on_first_access(self) -> None:
        root = a_root()
        try:
            assert isinstance(root.redis, RedisConnectionProvider)
            assert root._redis is not None
        finally:
            await root.aclose()

    async def test_close_without_touching_redis_is_a_no_op(self) -> None:
        root = a_root()
        await root.aclose()
        await root.aclose()

    async def test_close_is_idempotent_after_use(self) -> None:
        root = a_root()
        assert root.redis is not None
        await root.aclose()
        await root.aclose()

    async def test_context_manager_closes_the_pool(self) -> None:
        async with a_root() as root:
            provider = root.redis
        assert await provider.health_check() is False


class TestForwardingWiring:
    async def test_forwarding_is_exposed_through_its_ports(self) -> None:
        async with a_root(CRAWLER_FORWARDING_PEERS="node-b=http://127.0.0.1:8900") as root:
            transport: ForwardingTransport = root.forwarding_transport
            registry: EnvelopeRegistry = root.envelope_registry
            assert isinstance(transport, ForwardingClient)
            assert isinstance(registry, BoundedEnvelopeRegistry)
            assert root.forwarding_service.local_node_id == root.local_node_id

    async def test_building_the_root_opens_no_pool_and_binds_no_socket(self) -> None:
        # A node that never forwards should pay for neither.
        root = a_root()
        try:
            assert root._forwarding_client is None
            assert root._forwarding_server is None
        finally:
            await root.aclose()

    async def test_the_client_and_server_are_cached(self) -> None:
        async with a_root() as root:
            assert root.forwarding_client is root.forwarding_client
            assert root.forwarding_server is root.forwarding_server
            assert root.forwarding_service is root.forwarding_service

    async def test_the_serializer_is_shared_by_both_sides(self) -> None:
        # One codec per process, so the two directions cannot drift onto
        # different wire formats.
        async with a_root() as root:
            assert root.envelope_serializer is root.envelope_serializer
            assert isinstance(root.envelope_serializer, EnvelopeSerializer)

    async def test_the_registry_is_sized_from_configuration(self) -> None:
        async with a_root(CRAWLER_FORWARDING_SEEN_CAPACITY="7") as root:
            assert root.envelope_registry.size == 0
            for _ in range(20):
                root.envelope_registry.register(EnvelopeID.generate())
            assert root.envelope_registry.size == 7

    async def test_peers_come_from_configuration(self) -> None:
        async with a_root(CRAWLER_FORWARDING_PEERS="node-b=http://10.0.0.2:8900") as root:
            assert root.forwarding_client.peers.knows(NodeID("node-b")) is True
            assert root.forwarding_client.peers.knows(NodeID("node-z")) is False

    async def test_building_the_server_binds_nothing_until_started(self) -> None:
        async with a_root() as root:
            assert root.forwarding_server.running is False

    async def test_closing_the_root_releases_the_endpoint(self) -> None:
        root = a_root(CRAWLER_FORWARDING_LISTEN_PORT="0")
        server = root.forwarding_server
        await server.start()
        assert server.running is True
        await root.aclose()
        assert server.running is False

    async def test_an_admitted_envelope_reaches_the_wired_frontier(self) -> None:
        # End to end through the real object graph: the composition root's
        # forwarding service and its scheduler share one frontier.
        async with a_root(CRAWLER_NODE_ID="node-local") as root:
            envelope = ForwardingEnvelope(
                destination_node=root.local_node_id,
                entry=QueueEntry(
                    url=URL("https://example.com/wired"),
                    depth=0,
                    discovered_at=datetime(2026, 8, 4, tzinfo=UTC),
                ),
                created_at=datetime(2026, 8, 4, tzinfo=UTC),
            )

            assert await root.forwarding_service.accept(envelope) is True
            assert await root.forwarding_service.accept(envelope) is False
            assert await root.frontier.size() == 1


class TestOwnershipIndependenceFromRedis:
    async def test_ownership_resolves_without_any_redis_access(self) -> None:
        # The hot path must not touch the coordination store: this resolves
        # ownership with no pool ever created.
        root = a_root()
        try:
            root.ownership_service.register_node(NodeID("node-00"))
            root.ownership_service.register_node(NodeID("node-01"))
            owner = root.ownership_service.owner_for(DomainName("example.com"))
            assert owner in {NodeID("node-00"), NodeID("node-01")}
            assert root._redis is None
        finally:
            await root.aclose()


class TestColdStartOrdering:
    """The ring must be populated before anything tries to resolve ownership.

    Found by running the compose stack in milestone 19: a node started with
    seeds against a fresh Redis logged `cannot resolve owner: ring is empty`,
    dropped every seed, and then polled an empty frontier forever while
    reporting itself healthy. Both schedulers run their first tick immediately,
    but "immediately" means *when the event loop gets round to it*, and the
    caller's very next act is to seed.
    """

    def _cold_root(self, provider: RedisConnectionProvider, **env: str) -> CompositionRoot:
        return build_composition_root(
            MappingConfigSource({"CRAWLER_NODE_ID": "node-cold", **env}),
            redis_provider=provider,
        )

    async def test_observation_populates_the_ring_before_it_returns(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        root = self._cold_root(redis_provider)
        try:
            assert root.ownership_service.members() == ()
            await root.start_cluster_observation()
            # Not "eventually" — by the time the call returns. Anything weaker
            # is the race this exists to close.
            assert root.ownership_service.members() == (NodeID("node-cold"),)
        finally:
            await root.aclose()

    async def test_a_seed_can_be_routed_immediately_afterwards(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        """The property that actually matters, stated in the caller's terms."""
        root = self._cold_root(redis_provider, CRAWLER_SEED_URLS="https://example.com/")
        try:
            await root.start_cluster_observation()
            assert await root.submit_seeds() == 1
        finally:
            await root.aclose()

    async def test_this_node_is_in_the_ring_it_built(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        """Publishing precedes observing, or a node builds a ring without itself."""
        root = self._cold_root(redis_provider)
        try:
            await root.start_cluster_observation()
            owner = root.ownership_service.owner_for(DomainName("example.com"))
            assert owner == NodeID("node-cold")
        finally:
            await root.aclose()
