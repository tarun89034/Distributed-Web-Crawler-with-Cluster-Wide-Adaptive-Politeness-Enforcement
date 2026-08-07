"""Shared fixtures, chiefly the ephemeral Redis used by integration tests."""

import os
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from aiohttp import web
from redis.asyncio import Redis

from crawler.core.config import CrawlerConfig, HttpConfig, RedisConfig
from crawler.infrastructure.http import AiohttpFetcher, HttpSessionProvider
from crawler.infrastructure.persistence import RedisConnectionProvider, RetryPolicy
from tests.http_support import build_app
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
        # `testcontainers.community.redis` is where this moved; the old path
        # still works and warns. Imported by preference with a fallback rather
        # than pinned, so the suite runs against either version of the
        # package — a test-only dependency is not worth a floor that stops
        # someone running the tests.
        try:
            from testcontainers.community.redis import RedisContainer
        except ImportError:  # pragma: no cover - depends on the installed version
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


@pytest_asyncio.fixture
async def http_server() -> AsyncIterator[str]:
    """Start an ephemeral HTTP server and yield its base URL.

    Bound to port 0, so runs never collide on a fixed port.
    """
    # A short shutdown timeout so teardown does not wait out the handlers
    # that stall deliberately for the timeout tests.
    runner = web.AppRunner(build_app(), shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    try:
        address = runner.addresses[0]
        yield f"http://127.0.0.1:{address[1]}"
    finally:
        await runner.cleanup()


@pytest.fixture
def http_config() -> HttpConfig:
    """HTTP settings with short timeouts, so failure tests stay fast.

    ``allow_private_addresses=True`` because every fetcher test serves from a
    loopback server, which the address guard exists to refuse. Opting out here
    rather than weakening the default is deliberate: the tests that assert the
    guard *works* build their own config and leave it on.
    """
    return HttpConfig(
        connect_timeout_seconds=2.0,
        read_timeout_seconds=1.0,
        total_timeout_seconds=3.0,
        max_redirects=5,
        max_connections=50,
        max_connections_per_host=8,
        max_response_bytes=2 * 1024 * 1024,
        accept="text/html,*/*;q=0.8",
        accept_language="en",
        allow_private_addresses=True,
    )


@pytest.fixture
def crawler_config() -> CrawlerConfig:
    """Crawler identity settings, chiefly the User-Agent under test."""
    return CrawlerConfig(
        node_id="node-test",
        max_depth=3,
        max_concurrent_fetches=8,
        user_agent="DistributedCrawler/1.0",
        request_timeout_seconds=5.0,
    )


@pytest_asyncio.fixture
async def fetcher(
    http_config: HttpConfig, crawler_config: CrawlerConfig
) -> AsyncIterator[AiohttpFetcher]:
    """Yield a fetcher over its own session, closed on teardown."""
    provider = HttpSessionProvider.from_config(http_config, crawler_config)
    try:
        yield AiohttpFetcher(provider, http_config)
    finally:
        await provider.aclose()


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
