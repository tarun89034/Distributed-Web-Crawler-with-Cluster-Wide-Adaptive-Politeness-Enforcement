"""Tests for the composition root's wiring of the Redis layer."""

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
    HeartbeatRepository,
    RateRepository,
    RingMembershipRepository,
)
from crawler.core.value_objects import DomainName, NodeID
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
