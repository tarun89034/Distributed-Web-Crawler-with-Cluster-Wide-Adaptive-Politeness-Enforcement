"""Redis-backed seen-URL filter.

The bits live in one Redis string, shared by every node, addressed with
``SETBIT``/``GETBIT``. That is what makes deduplication *distributed*: a URL
recorded by one node is seen by all of them, without any node holding a copy
or asking a peer.
"""

from collections.abc import Awaitable, Callable
from typing import Final, final

from redis.exceptions import RedisError

from crawler.core.config import BloomFilterConfig
from crawler.core.exceptions import BloomFilterError, ConfigurationError, PersistenceError
from crawler.core.logging import get_logger
from crawler.core.models import BloomSnapshot
from crawler.core.value_objects import URL, URLFingerprint
from crawler.infrastructure.hashing import Sha256UrlFingerprinter, URLFingerprinter
from crawler.infrastructure.persistence.bloom_filter import BloomFilter
from crawler.infrastructure.persistence.connection import RedisConnectionProvider
from crawler.infrastructure.persistence.errors import translate
from crawler.infrastructure.persistence.retry import RetryPolicy, run_with_retry

_logger = get_logger(__name__)

#: Zero-argument coroutine factory, re-invoked per retry attempt.
type _Call[T] = Callable[[], Awaitable[T]]

#: Fill ratio at which the filter is logged as saturated. Chosen as the point
#: where the array is half full, which is exactly where the optimal-``k``
#: sizing puts it *at* the configured capacity — past this, the filter is
#: over the load it was designed for and its error rate is climbing.
_SATURATION_FILL_RATIO: Final = 0.5


@final
class RedisBloomRepository:
    """Stores the seen-URL bit array in Redis.

    Implements the :class:`~crawler.core.interfaces.BloomRepository` port.

    **Atomicity.** :meth:`check_and_add` issues its *k* ``GETBIT`` reads and
    *k* ``SETBIT`` writes inside a single ``MULTI``/``EXEC`` transaction.
    Redis executes a transaction without interleaving other clients' commands,
    so the reads observe the state at the start of the block and the writes
    apply at the end of it, with nothing in between. Two nodes discovering the
    same URL at the same instant therefore see exactly one "not seen" between
    them.

    Doing this as a read followed by a write would break precisely under the
    load a crawler generates: many nodes, many workers, the same popular URLs
    linked from every page. Both nodes would read all-zero, both would write,
    and both would crawl. Deduplication would appear to work in testing and
    fail in production, which is the worst available failure mode.

    A transaction is used rather than a Lua script deliberately. Both are
    atomic, but ``MULTI``/``EXEC`` needs no script loading, no ``NOSCRIPT``
    recovery path after a failover, and no Lua interpreter in the test
    backend — so the same code runs against a real server and against
    ``fakeredis`` with identical semantics.
    """

    __slots__ = ("_filter", "_fingerprinter", "_key", "_policy", "_provider")

    def __init__(
        self,
        provider: RedisConnectionProvider,
        policy: RetryPolicy,
        bloom_filter: BloomFilter,
        *,
        key: str,
        fingerprinter: URLFingerprinter | None = None,
    ) -> None:
        """Initialise the repository.

        Args:
            provider: Owner of the shared Redis client.
            policy: Backoff bounds for transient failures.
            bloom_filter: Sizing parameters and bit placement. Every node
                must be given identical parameters — they determine which
                bits a URL occupies, and nodes disagreeing about that would
                write into one array with two incompatible layouts.
            key: Redis key holding the bit array.
            fingerprinter: Derives the identity a URL is recorded under.
                Defaults to SHA-256.

        Raises:
            ConfigurationError: If ``key`` is empty.
        """
        if not key:
            raise ConfigurationError("bloom filter key must not be empty")
        self._provider = provider
        self._policy = policy
        self._filter = bloom_filter
        self._key = key
        self._fingerprinter = (
            fingerprinter if fingerprinter is not None else Sha256UrlFingerprinter()
        )

    @classmethod
    def from_config(
        cls,
        provider: RedisConnectionProvider,
        policy: RetryPolicy,
        config: BloomFilterConfig,
        *,
        fingerprinter: URLFingerprinter | None = None,
    ) -> "RedisBloomRepository":
        """Build a repository sized and keyed by ``config``."""
        return cls(
            provider,
            policy,
            BloomFilter.from_config(config),
            key=config.key,
            fingerprinter=fingerprinter,
        )

    @property
    def bloom_filter(self) -> BloomFilter:
        """The sizing parameters this repository writes under."""
        return self._filter

    @property
    def key(self) -> str:
        """The Redis key holding the bit array."""
        return self._key

    def fingerprint(self, url: URL) -> URLFingerprint:
        """Return the identity ``url`` is recorded under.

        Exposed for diagnosis — a URL wrongly suppressed as a duplicate can
        only be investigated through the bits it maps to. It performs no I/O
        and touches no state, so it cannot be mistaken for a membership test.
        """
        return self._fingerprinter.fingerprint(url)

    async def check_and_add(self, url: URL) -> bool:
        """Record ``url`` as seen and report whether it already was.

        Returns:
            ``True`` if every one of the URL's bits was already set — the URL
            has been seen, or has collided with others that together set all
            its bits. ``False`` if at least one bit was newly set, which is
            proof the URL is new.

        Raises:
            BloomFilterError: If the operation fails.
        """
        positions = self._filter.positions(self._fingerprinter.fingerprint(url))

        async def call() -> list[int]:
            # One round trip, one transaction: the reads see the state before
            # any of the writes in the same block, and no other client's
            # commands land between them.
            async with self._provider.client.pipeline(transaction=True) as pipe:
                for position in positions:
                    pipe.getbit(self._key, position)
                for position in positions:
                    pipe.setbit(self._key, position, 1)
                results: list[int] = await pipe.execute()
            return results

        results = await self._run(f"BLOOM CHECK-AND-ADD {self._key}", call)
        already_seen = all(bit == 1 for bit in results[: len(positions)])
        _logger.debug(
            "bloom check-and-add",
            extra={
                "url": url.value,
                "already_seen": already_seen,
                "positions": len(positions),
            },
        )
        return already_seen

    async def snapshot(self) -> BloomSnapshot:
        """Return an estimated view of the filter's current state.

        Counts the whole array with ``BITCOUNT``, which is linear in its
        size. That is fine for a status surface polled occasionally and would
        not be on a per-URL path, which is why nothing in
        :meth:`check_and_add` consults it.

        Raises:
            BloomFilterError: If the count fails.
        """

        async def call() -> int:
            count: int = await self._provider.client.bitcount(self._key)
            return count

        set_bits = await self._run(f"BITCOUNT {self._key}", call)
        snapshot = self._filter.snapshot(set_bits)
        self._log_snapshot(snapshot)
        return snapshot

    async def reset(self) -> None:
        """Delete the bit array, forgetting every URL.

        Not part of the port, and deliberately so: erasing the crawl's memory
        is an operational act, not something application logic should be able
        to reach. Tests and tooling use it.

        Raises:
            BloomFilterError: If the delete fails.
        """

        async def call() -> None:
            await self._provider.client.delete(self._key)

        await self._run(f"DEL {self._key}", call)
        _logger.info("bloom filter reset", extra={"key": self._key})

    def _log_snapshot(self, snapshot: BloomSnapshot) -> None:
        """Record the filter's state, loudly once it is over capacity."""
        fields = {
            "key": self._key,
            "estimated_insertions": snapshot.estimated_insertions,
            "capacity": self._filter.expected_elements,
            "bit_array_size": snapshot.bit_array_size,
            "hash_functions": snapshot.hash_functions,
            "fill_ratio": round(snapshot.fill_ratio, 6),
            "estimated_false_positive_rate": snapshot.estimated_false_positive_rate,
            "target_false_positive_rate": self._filter.target_false_positive_probability,
        }
        if snapshot.is_over_capacity(self._filter.target_false_positive_probability):
            # A saturated Bloom filter never errors — it just starts
            # discarding real URLs as duplicates. Nothing else will report
            # this, so it has to be said out loud.
            _logger.warning(
                "bloom filter is over its designed capacity; new URLs are being "
                "suppressed as duplicates at a rising rate",
                extra=fields,
            )
        elif snapshot.fill_ratio > _SATURATION_FILL_RATIO:
            _logger.info("bloom filter approaching capacity", extra=fields)
        else:
            _logger.debug("bloom filter snapshot", extra=fields)

    async def _run[T](self, operation: str, call: "_Call[T]") -> T:
        """Run ``call`` with retries, reporting failures as filter errors.

        The retry layer speaks ``PersistenceError`` because that is what a
        failing store is. Callers of this port asked about a URL, not about
        Redis, so it is re-raised as :class:`BloomFilterError` with the
        original chained — the same translation-at-the-boundary rule the rest
        of the package follows, applied one layer further in.
        """
        try:
            return await run_with_retry(operation, call, self._policy)
        except PersistenceError as error:
            raise BloomFilterError(f"bloom filter {operation} failed: {error.message}") from error
        except RedisError as error:  # pragma: no cover - retry translates these
            raise BloomFilterError(
                f"bloom filter {operation} failed: {type(error).__name__}"
            ) from translate(error, operation)

    def __repr__(self) -> str:
        return f"RedisBloomRepository(key={self._key!r}, {self._filter!r})"
