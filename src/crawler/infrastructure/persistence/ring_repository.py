"""Redis-backed ring membership storage."""

from collections.abc import Iterable, Sequence
from typing import final

from crawler.core.logging import get_logger
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence.connection import RedisConnectionProvider
from crawler.infrastructure.persistence.keys import RING_NODES_KEY
from crawler.infrastructure.persistence.responses import as_text_tuple
from crawler.infrastructure.persistence.retry import RetryPolicy, run_with_retry

_logger = get_logger(__name__)


@final
class RedisOwnershipRepository:
    """Stores cluster membership under ``ring:nodes``.

    Implements the
    :class:`~crawler.core.interfaces.RingMembershipRepository` port.

    What is stored is *membership* — the set of node identifiers — and
    nothing else. Domain assignments are never written down: given the same
    membership, every node builds an identical ring and computes the same
    owner locally, so an assignment table would be redundant state that could
    only ever disagree with the computation. This is why ``owner_for`` never
    touches Redis.

    A Redis set is the natural fit: membership is unordered, additions and
    removals are idempotent by construction, and ``SMEMBERS`` is a single
    round trip. Ordering is applied on read so callers see a stable sequence.

    One operational constraint follows from storing only membership: the
    virtual-node count is deployment configuration
    (``CRAWLER_HASH_RING_VIRTUAL_NODES``) rather than shared state, so nodes
    configured with different counts would build different rings from the
    same membership. The PRD fixes the keyspace at ``ring:nodes``, so that
    value is not published here; keeping it uniform is a deployment concern.
    """

    __slots__ = ("_policy", "_provider")

    def __init__(self, provider: RedisConnectionProvider, policy: RetryPolicy) -> None:
        self._provider = provider
        self._policy = policy

    async def add_node(self, node_id: NodeID) -> None:
        """Record ``node_id`` as a member; a repeat add changes nothing.

        Raises:
            PersistenceError: If the write fails.
        """

        async def call() -> None:
            await self._provider.client.sadd(RING_NODES_KEY, node_id.value)

        await run_with_retry(f"SADD {RING_NODES_KEY}", call, self._policy)
        # Adapter-level detail at DEBUG; the membership *event* is logged at
        # INFO by the service that drives it, and duplicating it here would
        # double every cluster change in the log stream.
        _logger.debug("ring membership added", extra={"node_id": node_id.value})

    async def remove_node(self, node_id: NodeID) -> None:
        """Drop ``node_id`` from membership; removing an absent node is a no-op.

        Raises:
            PersistenceError: If the write fails.
        """

        async def call() -> None:
            await self._provider.client.srem(RING_NODES_KEY, node_id.value)

        await run_with_retry(f"SREM {RING_NODES_KEY}", call, self._policy)
        _logger.debug("ring membership removed", extra={"node_id": node_id.value})

    async def list_nodes(self) -> Sequence[NodeID]:
        """Return every member, ordered by identifier.

        Redis sets are unordered; sorting here means two nodes reading the
        same membership build their rings from an identical sequence.

        Raises:
            PersistenceError: If the read fails.
            ValidationError: If a stored member is not a valid node id.
        """

        async def call() -> tuple[str, ...]:
            return as_text_tuple(await self._provider.client.smembers(RING_NODES_KEY))

        members = await run_with_retry(f"SMEMBERS {RING_NODES_KEY}", call, self._policy)
        return tuple(NodeID(value) for value in sorted(members))

    async def replace_nodes(self, node_ids: Iterable[NodeID]) -> None:
        """Atomically replace membership with ``node_ids``.

        Delete and repopulate run in one ``MULTI``/``EXEC`` transaction, so a
        concurrent reader sees either the old membership or the new one and
        never an empty ring mid-rewrite.

        Raises:
            PersistenceError: If the write fails.
        """
        values = [node_id.value for node_id in node_ids]

        async def call() -> None:
            async with self._provider.client.pipeline(transaction=True) as pipeline:
                pipeline.delete(RING_NODES_KEY)
                if values:
                    pipeline.sadd(RING_NODES_KEY, *values)
                await pipeline.execute()

        await run_with_retry(f"MULTI replace {RING_NODES_KEY}", call, self._policy)
        _logger.info("ring membership replaced", extra={"cluster_size": len(values)})
