"""Shared fixtures, chiefly the ephemeral Redis used by integration tests."""

import os
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from redis.asyncio import Redis

from crawler.core.config import RedisConfig
from crawler.infrastructure.persistence import RedisConnectionProvider, RetryPolicy
from tests.redis_support import (
    TEST_REDIS_URL_VAR,
    RedisBackend,
    RedisTarget,
    build_client,
    choose_backend,
    docker_is_available,
)


def pytest_report_header() -> str:
    """Announce which Redis implementation integration tests will use."""
    return f"redis backend: {choose_backend().value}"


@pytest.fixture(scope="session")
def redis_target() -> Iterator[RedisTarget]:
    """Select the Redis backend once and keep it for the whole session."""
    external = os.environ.get(TEST_REDIS_URL_VAR)
    if external:
        yield RedisTarget(RedisBackend.EXTERNAL, external)
        return

    if docker_is_available():
        from testcontainers.redis import RedisContainer

        with RedisContainer("redis:7-alpine") as container:
            host = container.get_container_host_ip()
            port = container.get_exposed_port(container.port)
            yield RedisTarget(RedisBackend.CONTAINER, f"redis://{host}:{port}/0")
        return

    yield RedisTarget(RedisBackend.FAKE, None)


@pytest_asyncio.fixture
async def redis_client(redis_target: RedisTarget) -> AsyncIterator[Redis]:
    """Yield a clean client, flushing the database around each test."""
    client = build_client(redis_target)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def redis_provider(
    redis_client: Redis,
) -> AsyncIterator[RedisConnectionProvider]:
    """Yield a provider over the test client.

    ``owns_client=False``: the ``redis_client`` fixture already closes it, and
    a double close would mask a genuine lifecycle bug.
    """
    provider = RedisConnectionProvider(redis_client, owns_client=False)
    try:
        yield provider
    finally:
        await provider.aclose()


@pytest.fixture
def retry_policy() -> RetryPolicy:
    """A fast, deterministic policy for integration tests."""
    return RetryPolicy(
        max_attempts=3,
        base_delay_seconds=0.001,
        max_delay_seconds=0.01,
        jitter=False,
    )


@pytest.fixture
def redis_config() -> RedisConfig:
    """A valid Redis configuration block, for wiring tests."""
    return RedisConfig(
        host="localhost",
        port=6379,
        db=0,
        password=None,
        connection_timeout_seconds=5.0,
        max_connections=8,
        max_retry_attempts=3,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=1.0,
    )
