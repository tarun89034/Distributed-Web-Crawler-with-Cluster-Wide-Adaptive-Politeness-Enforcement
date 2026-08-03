"""Ephemeral Redis backing for integration tests.

Repository tests run against a real Redis implementation, never a mock. The
backend is chosen in descending order of fidelity:

1. ``CRAWLER_TEST_REDIS_URL`` — an already-running server, used as given.
2. Testcontainers — a throwaway ``redis:7-alpine`` container, when a Docker
   daemon is reachable.
3. ``fakeredis`` — an in-process implementation of the Redis command set,
   including expiry semantics.

The third is a genuine implementation rather than a stand-in with canned
answers: the same test bodies exercise real ``SET``/``GET``/``SCAN``/``PTTL``
behaviour whichever backend is selected. The choice is printed in the pytest
header so it is never ambiguous which one ran.
"""

import os
from dataclasses import dataclass
from enum import StrEnum

from redis.asyncio import Redis

TEST_REDIS_URL_VAR = "CRAWLER_TEST_REDIS_URL"


class RedisBackend(StrEnum):
    """Which Redis implementation the session is running against."""

    EXTERNAL = "external-server"
    CONTAINER = "testcontainers"
    FAKE = "fakeredis"


@dataclass(frozen=True, slots=True)
class RedisTarget:
    """A selected backend and how to connect to it."""

    backend: RedisBackend
    url: str | None


def docker_is_available() -> bool:
    """Return whether a Docker daemon is reachable."""
    try:
        import docker
    except ImportError:  # pragma: no cover - dev dependency is installed
        return False
    try:
        docker.from_env().ping()
    except Exception:
        # Any failure — no daemon, no socket, no permission — makes the
        # container backend unusable; the caller falls through to fakeredis.
        return False
    return True


def choose_backend() -> RedisBackend:
    """Return the backend that would be used, without starting anything."""
    if os.environ.get(TEST_REDIS_URL_VAR):
        return RedisBackend.EXTERNAL
    if docker_is_available():
        return RedisBackend.CONTAINER
    return RedisBackend.FAKE


def build_client(target: RedisTarget) -> Redis:
    """Return a fresh client for ``target``.

    ``decode_responses`` is enabled to match how the composition root builds
    its pool, so tests see the same response shapes production does.
    """
    if target.backend is RedisBackend.FAKE:
        import fakeredis.aioredis

        return fakeredis.aioredis.FakeRedis(decode_responses=True)
    if target.url is None:  # pragma: no cover - defensive
        raise RuntimeError(f"backend {target.backend} requires a url")
    return Redis.from_url(target.url, decode_responses=True)
