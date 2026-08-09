"""Benchmark distributed URL deduplication.

Measures what it costs to answer "have I seen this URL?": fingerprinting and
bit placement on their own, insert and lookup throughput, the memory the
filter occupies, and the false-positive rate actually achieved against the
one it was sized for.

Two things are measured separately, because they have very different costs
and very different fixes:

- **The algorithm** — fingerprint, positions, bits — against a local array.
  This is CPU, and it bounds how fast deduplication could ever go.
- **The store** — the same operation through Redis. This is a round trip per
  URL, and it is what a deployment actually pays.

Redis is only measured if one is reachable; the algorithm numbers always run.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_bloom.py
    CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_bloom.py
"""

import asyncio
import os
import time
from typing import Final

from crawler.application.services import DeduplicationService
from crawler.core.config import BloomFilterConfig, LogFormat, LoggingConfig, RedisConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import URL
from crawler.infrastructure.hashing import Sha256UrlFingerprinter
from crawler.infrastructure.persistence import (
    BloomFilter,
    RedisBloomRepository,
    RedisConnectionProvider,
    RetryPolicy,
)

INSERTS: Final = 1_000_000
PROBES: Final = 200_000
REDIS_OPERATIONS: Final = 5_000
TARGET_FALSE_POSITIVE_RATE: Final = 0.01

#: How many deduplication calls are in flight at once in the concurrent phase.
#: Each one holds a pooled connection for the length of its transaction, so the
#: pool below is sized to match: redis-py's pool does not queue, it raises
#: ``MaxConnectionsError`` the moment a caller asks for one connection more
#: than it holds. Two numbers that must agree, kept as one.
REDIS_CONCURRENCY: Final = 64

_logger = get_logger("benchmark.bloom")


def a_url(index: int) -> URL:
    """Return a distinct, realistic URL for ``index``."""
    return URL(f"https://site{index % 997}.example/path/{index}?q={index}")


def an_unseen_url(index: int) -> URL:
    """Return a URL guaranteed never to have been inserted."""
    return URL(f"https://unseen{index}.example/never/{index}")


class LocalBits:
    """A bit array addressed exactly as the Redis one is."""

    __slots__ = ("_bits",)

    def __init__(self, size_in_bits: int) -> None:
        self._bits = bytearray((size_in_bits + 7) // 8)

    def get(self, position: int) -> int:
        """Return the bit at ``position``."""
        return (self._bits[position >> 3] >> (7 - (position & 7))) & 1

    def set(self, position: int) -> None:
        """Set the bit at ``position``."""
        self._bits[position >> 3] |= 1 << (7 - (position & 7))

    def count(self) -> int:
        """Return how many bits are set."""
        return int.from_bytes(self._bits, "big").bit_count()


def report(name: str, count: int, seconds: float, extra: str = "") -> None:
    """Log throughput and per-operation cost for one phase."""
    _logger.info(
        "%-30s n=%8d  %8.2f us/op  %10.0f ops/s%s",
        name,
        count,
        seconds / count * 1_000_000 if count else 0.0,
        count / seconds if seconds else 0.0,
        extra,
    )


def measure_fingerprinting() -> None:
    """Report the cost of turning a URL into its identity."""
    fingerprinter = Sha256UrlFingerprinter()
    urls = [a_url(index) for index in range(100_000)]

    start = time.perf_counter()
    for url in urls:
        fingerprinter.fingerprint(url)
    report("fingerprint", len(urls), time.perf_counter() - start)


def measure_positions() -> None:
    """Report the cost of placing a fingerprint's bits.

    Double hashing means this is arithmetic over an existing digest rather
    than *k* further hashes, which is what keeps it well under the cost of
    the fingerprint itself.
    """
    parameters = BloomFilter(INSERTS, TARGET_FALSE_POSITIVE_RATE)
    fingerprinter = Sha256UrlFingerprinter()
    fingerprints = [fingerprinter.fingerprint(a_url(index)) for index in range(100_000)]

    start = time.perf_counter()
    for fingerprint in fingerprints:
        parameters.positions(fingerprint)
    report(
        "bit placement",
        len(fingerprints),
        time.perf_counter() - start,
        f"  k={parameters.hash_functions}",
    )


def measure_local_filter() -> tuple[BloomFilter, LocalBits]:
    """Report insert throughput against a local array, and return the filter."""
    parameters = BloomFilter(INSERTS, TARGET_FALSE_POSITIVE_RATE)
    bits = LocalBits(parameters.bit_array_size)
    fingerprinter = Sha256UrlFingerprinter()

    start = time.perf_counter()
    for index in range(INSERTS):
        for position in parameters.positions(fingerprinter.fingerprint(a_url(index))):
            bits.set(position)
    elapsed = time.perf_counter() - start
    report("insert (local array)", INSERTS, elapsed)
    return parameters, bits


def measure_local_lookups(parameters: BloomFilter, bits: LocalBits) -> None:
    """Report lookup throughput against a populated local array."""
    fingerprinter = Sha256UrlFingerprinter()
    urls = [a_url(index) for index in range(PROBES)]

    start = time.perf_counter()
    for url in urls:
        positions = parameters.positions(fingerprinter.fingerprint(url))
        all(bits.get(position) == 1 for position in positions)
    report("lookup (local array)", PROBES, time.perf_counter() - start)


def measure_memory(parameters: BloomFilter, bits: LocalBits) -> None:
    """Report what the filter occupies, and what the same set would cost."""
    snapshot = parameters.snapshot(bits.count())
    # A set of the raw URLs, for comparison: the strings plus per-object
    # overhead, which is what the filter is bought instead of.
    average_url_bytes = sum(len(a_url(index).value) for index in range(1_000)) / 1_000
    naive_bytes = INSERTS * (average_url_bytes + 49)
    _logger.info(
        "%-30s n=%8d  %8.2f MiB  %6.2f bits/url  naive set ~%.0f MiB (%.0fx)",
        "memory",
        INSERTS,
        snapshot.bit_array_bytes / 1024 / 1024,
        snapshot.bit_array_size / INSERTS,
        naive_bytes / 1024 / 1024,
        naive_bytes / snapshot.bit_array_bytes,
    )
    _logger.info(
        "%-30s m=%d  k=%d  fill=%.4f  estimated_insertions=%d (actual %d)",
        "filter state",
        snapshot.bit_array_size,
        snapshot.hash_functions,
        snapshot.fill_ratio,
        snapshot.estimated_insertions,
        INSERTS,
    )


def measure_false_positive_rate(parameters: BloomFilter, bits: LocalBits) -> None:
    """Report the achieved error rate against the one it was sized for."""
    fingerprinter = Sha256UrlFingerprinter()
    positives = 0
    for index in range(PROBES):
        positions = parameters.positions(fingerprinter.fingerprint(an_unseen_url(index)))
        if all(bits.get(position) == 1 for position in positions):
            positives += 1
    measured = positives / PROBES
    predicted = parameters.estimated_false_positive_rate(bits.count())
    _logger.info(
        "%-30s n=%8d  measured=%.5f  predicted=%.5f  target=%.5f",
        "false positive rate",
        PROBES,
        measured,
        predicted,
        TARGET_FALSE_POSITIVE_RATE,
    )


def redis_settings() -> RedisConfig:
    """Return connection settings from the environment, with local defaults."""
    return RedisConfig(
        host=os.environ.get("CRAWLER_REDIS_HOST", "localhost"),
        port=int(os.environ.get("CRAWLER_REDIS_PORT", "6379")),
        db=int(os.environ.get("CRAWLER_REDIS_DB", "0")),
        password=os.environ.get("CRAWLER_REDIS_PASSWORD"),
        connection_timeout_seconds=2.0,
        max_connections=REDIS_CONCURRENCY,
        max_retry_attempts=1,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=1.0,
    )


async def measure_redis() -> None:
    """Report insert and lookup throughput through the real store.

    Each operation is one ``MULTI``/``EXEC`` round trip carrying 2k bit
    commands. That round trip, not the arithmetic, is what dominates.
    """
    config = BloomFilterConfig(
        key="benchmark:seen-urls",
        expected_items=INSERTS,
        false_positive_rate=TARGET_FALSE_POSITIVE_RATE,
    )
    async with RedisConnectionProvider.from_config(redis_settings()) as provider:
        if not await provider.health_check():
            _logger.info(
                "%-30s skipped: no Redis reachable at %s:%d "
                "(set CRAWLER_REDIS_HOST to include this section)",
                "redis round trip",
                redis_settings().host,
                redis_settings().port,
            )
            return

        repository = RedisBloomRepository.from_config(
            provider,
            RetryPolicy(max_attempts=1, base_delay_seconds=0.01, max_delay_seconds=0.1),
            config,
        )
        await repository.reset()
        service = DeduplicationService(repository, Sha256UrlFingerprinter())

        start = time.perf_counter()
        for index in range(REDIS_OPERATIONS):
            await service.check_and_add(a_url(index))
        report("insert (redis, sequential)", REDIS_OPERATIONS, time.perf_counter() - start)

        start = time.perf_counter()
        for index in range(REDIS_OPERATIONS):
            await service.check_and_add(a_url(index))
        report("lookup (redis, sequential)", REDIS_OPERATIONS, time.perf_counter() - start)

        start = time.perf_counter()
        for offset in range(0, REDIS_OPERATIONS, REDIS_CONCURRENCY):
            batch = range(offset, min(offset + REDIS_CONCURRENCY, REDIS_OPERATIONS))
            await asyncio.gather(*(service.check_and_add(a_url(i + INSERTS)) for i in batch))
        report(
            f"insert (redis, {REDIS_CONCURRENCY} at once)",
            REDIS_OPERATIONS,
            time.perf_counter() - start,
        )

        snapshot = await service.snapshot()
        _logger.info(
            "%-30s estimated_insertions=%d  fill=%.6f  fpr=%.6f",
            "redis filter state",
            snapshot.estimated_insertions,
            snapshot.fill_ratio,
            snapshot.estimated_false_positive_rate,
        )
        await repository.reset()


async def main() -> None:
    """Run every deduplication benchmark."""
    # The crawler's own loggers are quietened: deduplication narrates every
    # accepted URL at INFO, and a million of those would be measured rather
    # than merely unreadable.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.TEXT))
    _logger.setLevel("INFO")

    _logger.info("bloom benchmark: %d inserts, %d probes", INSERTS, PROBES)
    measure_fingerprinting()
    measure_positions()
    parameters, bits = measure_local_filter()
    measure_local_lookups(parameters, bits)
    measure_memory(parameters, bits)
    measure_false_positive_rate(parameters, bits)
    await measure_redis()


if __name__ == "__main__":
    asyncio.run(main())
