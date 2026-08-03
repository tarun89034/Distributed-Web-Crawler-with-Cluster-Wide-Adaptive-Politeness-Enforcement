"""Tests for connection management, health checking, and recovery."""

import pytest
from redis.asyncio import Redis

from crawler.core.config import RedisConfig
from crawler.core.interfaces import ConfigurationProvider
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence import (
    RedisConnectionProvider,
    RedisOwnershipRepository,
    RetryPolicy,
)


class TestProviderLifecycle:
    async def test_client_is_available_before_close(self, redis_client: Redis) -> None:
        provider = RedisConnectionProvider(redis_client, owns_client=False)
        assert provider.client is redis_client
        await provider.aclose()

    async def test_client_access_after_close_is_a_programming_error(
        self, redis_client: Redis
    ) -> None:
        provider = RedisConnectionProvider(redis_client, owns_client=False)
        await provider.aclose()
        # A wiring bug, not a storage failure — so not a PersistenceError.
        with pytest.raises(RuntimeError, match="closed"):
            _ = provider.client

    async def test_close_is_idempotent(self, redis_client: Redis) -> None:
        provider = RedisConnectionProvider(redis_client, owns_client=False)
        await provider.aclose()
        await provider.aclose()

    async def test_context_manager_closes_on_exit(self, redis_client: Redis) -> None:
        async with RedisConnectionProvider(redis_client, owns_client=False) as provider:
            assert await provider.health_check()
        with pytest.raises(RuntimeError):
            _ = provider.client

    async def test_owns_client_false_leaves_the_client_usable(self, redis_client: Redis) -> None:
        provider = RedisConnectionProvider(redis_client, owns_client=False)
        await provider.aclose()
        # The fixture still owns it, so it must still work.
        assert await redis_client.ping()


class TestHealthCheck:
    async def test_reports_healthy_against_a_live_server(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        assert await redis_provider.health_check() is True

    async def test_reports_unhealthy_after_close(self, redis_client: Redis) -> None:
        provider = RedisConnectionProvider(redis_client, owns_client=False)
        await provider.aclose()
        assert await provider.health_check() is False

    async def test_unreachable_server_reports_unhealthy_without_raising(self) -> None:
        # A probe endpoint that raises is worse than one returning False.
        config = RedisConfig(
            host="127.0.0.1",
            port=1,  # Nothing listens here.
            db=0,
            password=None,
            connection_timeout_seconds=0.25,
            max_connections=2,
            max_retry_attempts=1,
            retry_base_delay_seconds=0.01,
            retry_max_delay_seconds=0.05,
        )
        provider = RedisConnectionProvider.from_config(config)
        try:
            assert await provider.health_check() is False
        finally:
            await provider.aclose()


class TestConnectionRecovery:
    async def test_operations_resume_after_connections_are_dropped(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        repository = RedisOwnershipRepository(redis_provider, retry_policy)
        await repository.add_node(NodeID("node-00"))

        # Force every pooled connection shut, as a server restart or a
        # network blip would. redis-py must reconnect transparently.
        await redis_provider.client.connection_pool.disconnect()

        await repository.add_node(NodeID("node-01"))
        assert await repository.list_nodes() == (NodeID("node-00"), NodeID("node-01"))

    async def test_health_check_recovers_after_a_drop(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        assert await redis_provider.health_check() is True
        await redis_provider.client.connection_pool.disconnect()
        assert await redis_provider.health_check() is True


class TestPoolConstruction:
    async def test_from_config_builds_a_working_provider(self, redis_config: RedisConfig) -> None:
        # Construction performs no I/O, so this succeeds whether or not a
        # server is listening — that is what keeps startup non-blocking.
        provider = RedisConnectionProvider.from_config(redis_config)
        try:
            assert provider.client is not None
        finally:
            await provider.aclose()

    async def test_pool_honours_the_configured_size(self, redis_config: RedisConfig) -> None:
        provider = RedisConnectionProvider.from_config(redis_config)
        try:
            assert provider.client.connection_pool.max_connections == redis_config.max_connections
        finally:
            await provider.aclose()

    async def test_two_providers_are_independent(self, redis_config: RedisConfig) -> None:
        # No globals: closing one must not disturb the other.
        first = RedisConnectionProvider.from_config(redis_config)
        second = RedisConnectionProvider.from_config(redis_config)
        try:
            await first.aclose()
            assert second.client is not None
        finally:
            await second.aclose()


class TestConfigurationProviderConformance:
    def test_config_loader_satisfies_the_port(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        provider: ConfigurationProvider = ConfigLoader(MappingConfigSource({}))
        assert provider.load().redis.host == "localhost"

    def test_retry_policy_is_derived_from_config(self, redis_config: RedisConfig) -> None:
        policy = RetryPolicy.from_config(redis_config)
        assert policy.max_attempts == redis_config.max_retry_attempts
        assert policy.base_delay_seconds == redis_config.retry_base_delay_seconds
        assert policy.max_delay_seconds == redis_config.retry_max_delay_seconds
