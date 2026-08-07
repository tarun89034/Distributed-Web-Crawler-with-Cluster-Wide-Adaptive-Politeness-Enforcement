"""Redis-backed heartbeat storage."""

from collections.abc import Sequence
from typing import final

from crawler.core.logging import get_logger
from crawler.core.models import Heartbeat
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence.connection import RedisConnectionProvider
from crawler.infrastructure.persistence.keys import (
    HEARTBEAT_SCAN_PATTERN,
    heartbeat_key,
)
from crawler.infrastructure.persistence.responses import as_text, as_text_list, as_text_tuple
from crawler.infrastructure.persistence.retry import RetryPolicy, run_with_retry
from crawler.infrastructure.persistence.serialization import decode_heartbeat, encode_heartbeat

_logger = get_logger(__name__)

#: Keys fetched per SCAN round trip. Large enough to keep scans cheap, small
#: enough that no single call blocks the server noticeably.
_SCAN_BATCH = 256


@final
class RedisHeartbeatRepository:
    """Stores node liveness signals under ``heartbeat:{node_id}``.

    Implements the :class:`~crawler.core.interfaces.HeartbeatRepository`
    port. Entries carry a TTL, so liveness is expressed by the *existence* of
    a key rather than by comparing timestamps: a node that stops publishing
    vanishes on its own, with no reaper process and no clock comparison
    between machines.

    Interpreting that absence — deciding a node is dead and reassigning its
    work — is not this class's job. It belongs to the failure detector and the
    recovery coordinator, which read what this stores and conclude nothing
    here.
    """

    __slots__ = ("_policy", "_provider", "_ttl_seconds")

    def __init__(
        self,
        provider: RedisConnectionProvider,
        policy: RetryPolicy,
        *,
        ttl_seconds: float,
    ) -> None:
        """Initialise the repository.

        Args:
            provider: Owner of the Redis client.
            policy: Backoff bounds for transient failures.
            ttl_seconds: Expiry applied to every published heartbeat.

        Raises:
            ValueError: If ``ttl_seconds`` is not positive.
        """
        if ttl_seconds <= 0:
            raise ValueError(f"ttl_seconds must be > 0, got {ttl_seconds}")
        self._provider = provider
        self._policy = policy
        self._ttl_seconds = ttl_seconds

    @property
    def ttl_seconds(self) -> float:
        """Expiry applied to each published heartbeat."""
        return self._ttl_seconds

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Store ``heartbeat`` as its node's latest signal, with a TTL.

        Raises:
            PersistenceError: If the write fails, or the heartbeat cannot be
                encoded.
        """
        key = heartbeat_key(heartbeat.node_id)
        payload = encode_heartbeat(heartbeat)
        # Milliseconds, so sub-second TTLs remain expressible.
        expiry_ms = max(1, int(self._ttl_seconds * 1000))

        async def call() -> None:
            await self._provider.client.set(key, payload, px=expiry_ms)

        await run_with_retry(f"SET {key}", call, self._policy)
        _logger.debug(
            "heartbeat published",
            extra={
                "node_id": heartbeat.node_id.value,
                "sequence": heartbeat.sequence,
                "ttl_seconds": self._ttl_seconds,
            },
        )

    async def load_heartbeat(self, node_id: NodeID) -> Heartbeat | None:
        """Return ``node_id``'s heartbeat, or ``None`` if absent or expired.

        Raises:
            PersistenceError: If the read fails or the stored payload is
                malformed.
        """
        key = heartbeat_key(node_id)

        async def call() -> str | None:
            return as_text(await self._provider.client.get(key))

        raw = await run_with_retry(f"GET {key}", call, self._policy)
        if raw is None:
            return None
        return decode_heartbeat(raw)

    async def delete_heartbeat(self, node_id: NodeID) -> None:
        """Remove ``node_id``'s heartbeat entry, whether or not it exists.

        Raises:
            PersistenceError: If the delete fails.
        """
        key = heartbeat_key(node_id)

        async def call() -> None:
            await self._provider.client.delete(key)

        await run_with_retry(f"DEL {key}", call, self._policy)
        _logger.debug("heartbeat deleted", extra={"node_id": node_id.value})

    async def latest_for_all(self) -> Sequence[Heartbeat]:
        """Return every unexpired heartbeat currently stored.

        Uses ``SCAN`` rather than ``KEYS``: scanning is cursor-based and
        never blocks the server for the whole keyspace. Entries that expire
        mid-scan are skipped rather than treated as corruption.

        Raises:
            PersistenceError: If a read fails or a stored payload is
                malformed.
        """
        keys = await self._scan_heartbeat_keys()
        if not keys:
            return ()

        async def call() -> list[str | None]:
            return as_text_list(await self._provider.client.mget(keys))

        values = await run_with_retry("MGET heartbeats", call, self._policy)
        return tuple(decode_heartbeat(raw) for raw in values if raw is not None)

    async def _scan_heartbeat_keys(self) -> list[str]:
        """Return every key matching the heartbeat prefix."""
        keys: list[str] = []
        cursor = 0
        while True:

            async def call(current: int = cursor) -> tuple[int, tuple[str, ...]]:
                next_cursor, batch = await self._provider.client.scan(
                    cursor=current, match=HEARTBEAT_SCAN_PATTERN, count=_SCAN_BATCH
                )
                return int(next_cursor), as_text_tuple(batch)

            cursor, found = await run_with_retry("SCAN heartbeats", call, self._policy)
            keys.extend(found)
            if cursor == 0:
                return keys
