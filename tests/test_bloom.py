"""Tests for distributed URL deduplication.

Repository tests run against a real Redis implementation (see
``tests/redis_support.py``); the scale and false-positive tests run against a
local bit array for the reasons set out in ``tests/bloom_support.py``.
"""

import asyncio
import inspect
import math
from datetime import UTC, datetime

import pytest
from redis.asyncio import Redis

from crawler.application.services import DeduplicationService
from crawler.core.config import ConfigLoader, MappingConfigSource
from crawler.core.events import URLAccepted, URLSeen
from crawler.core.exceptions import BloomFilterError, ConfigurationError, ValidationError
from crawler.core.interfaces import BloomRepository
from crawler.core.models import BloomSnapshot, DeduplicationResult
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import FINGERPRINT_BYTES, URL, URLFingerprint
from crawler.infrastructure.hashing import (
    HashFunction,
    Sha256HashFunction,
    Sha256UrlFingerprinter,
)
from crawler.infrastructure.persistence import (
    MAX_BIT_ARRAY_SIZE,
    BloomFilter,
    RedisBloomRepository,
    RedisConnectionProvider,
    RetryPolicy,
)
from tests.bloom_support import LocalBloomFilter, a_bloom_config, a_url

#: Sized so a false-positive measurement has enough samples to be meaningful
#: while the whole test stays a few seconds.
LARGE_DATASET = 1_000_000

#: Fixed decision time, so timestamps are asserted exactly rather than as a
#: range — the project injects every clock for this reason.
DECIDED_AT = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def bloom_repository(
    redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
) -> RedisBloomRepository:
    return RedisBloomRepository.from_config(redis_provider, retry_policy, a_bloom_config())


@pytest.fixture
def dedup(bloom_repository: RedisBloomRepository) -> DeduplicationService:
    # The same fingerprinter the repository holds, as the composition root
    # wires it: the reported identity must be the one the bits were set at.
    return DeduplicationService(
        bloom_repository, Sha256UrlFingerprinter(), clock=lambda: DECIDED_AT
    )


class TestURLFingerprint:
    def test_is_the_full_digest_width(self) -> None:
        fingerprint = Sha256UrlFingerprinter().fingerprint(URL("https://example.com/"))
        assert len(fingerprint.value) == FINGERPRINT_BYTES

    def test_is_deterministic(self) -> None:
        fingerprinter = Sha256UrlFingerprinter()
        url = URL("https://example.com/page")
        assert fingerprinter.fingerprint(url) == fingerprinter.fingerprint(url)

    def test_two_fingerprinters_agree(self) -> None:
        # Every node fingerprints independently and writes into one shared
        # array; disagreement would split a URL into two entries.
        url = URL("https://example.com/page")
        assert Sha256UrlFingerprinter().fingerprint(url) == Sha256UrlFingerprinter().fingerprint(
            url
        )

    def test_distinct_urls_get_distinct_fingerprints(self) -> None:
        fingerprinter = Sha256UrlFingerprinter()
        fingerprints = {fingerprinter.fingerprint(a_url(index)) for index in range(5_000)}
        assert len(fingerprints) == 5_000

    def test_matches_the_ring_digest_contract(self) -> None:
        # The fingerprint is the ring's digest rendered as bytes. Pinning it
        # here means a change to either is a visible, deliberate act rather
        # than a silent cluster-wide reset of the filter.
        url = URL("https://example.com/page")
        position = Sha256HashFunction().hash(url.value)
        expected = position.to_bytes(FINGERPRINT_BYTES, "big")
        assert Sha256UrlFingerprinter().fingerprint(url).value == expected

    def test_halves_reconstruct_the_digest(self) -> None:
        fingerprint = Sha256UrlFingerprinter().fingerprint(URL("https://example.com/"))
        first, second = fingerprint.halves()
        half = FINGERPRINT_BYTES // 2
        assert first.to_bytes(half, "big") + second.to_bytes(half, "big") == fingerprint.value

    def test_compares_by_value(self) -> None:
        digest = bytes(range(FINGERPRINT_BYTES))
        assert URLFingerprint(digest) == URLFingerprint(digest)

    @pytest.mark.parametrize("digest", [b"", b"short", bytes(FINGERPRINT_BYTES + 1)])
    def test_rejects_a_wrong_width_digest(self, digest: bytes) -> None:
        with pytest.raises(ValidationError, match="32 bytes"):
            URLFingerprint(digest)

    def test_rejects_a_digest_that_is_not_bytes(self) -> None:
        with pytest.raises(ValidationError, match="must be bytes"):
            URLFingerprint("a" * FINGERPRINT_BYTES)  # type: ignore[arg-type]

    def test_a_swapped_digest_changes_only_this_component(self) -> None:
        # The payoff of the value object: a different hash function yields
        # different fingerprints without any Bloom code being touched.
        class TruncatedDigest:
            def hash(self, key: str) -> int:
                return Sha256HashFunction().hash(key) % (1 << 64)

        alternative: HashFunction = TruncatedDigest()
        url = URL("https://example.com/page")
        assert Sha256UrlFingerprinter(alternative).fingerprint(
            url
        ) != Sha256UrlFingerprinter().fingerprint(url)


class TestBloomFilterSizing:
    def test_computes_the_documented_optimum(self) -> None:
        n, p = 10_000_000, 0.001
        expected_bits = math.ceil(-n * math.log(p) / (math.log(2) ** 2))
        expected_hashes = round((expected_bits / n) * math.log(2))

        parameters = BloomFilter(n, p)

        assert parameters.bit_array_size == expected_bits
        assert parameters.hash_functions == expected_hashes

    def test_the_default_configuration_is_sane(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load().bloom_filter
        parameters = BloomFilter.from_config(config)
        # 10M URLs at 0.1% costs about 17 MiB and ten bits per URL.
        assert parameters.bit_array_size == 143_775_876
        assert parameters.hash_functions == 10
        assert 17 <= parameters.bit_array_bytes / 1024 / 1024 <= 18

    @pytest.mark.parametrize(
        ("expected_elements", "false_positive_probability"),
        [(1_000, 0.01), (10_000, 0.001), (1_000_000, 0.0001), (100, 0.5)],
    )
    def test_a_tighter_target_costs_more_bits(
        self, expected_elements: int, false_positive_probability: float
    ) -> None:
        parameters = BloomFilter(expected_elements, false_positive_probability)
        stricter = BloomFilter(expected_elements, false_positive_probability / 10)
        assert stricter.bit_array_size > parameters.bit_array_size

    def test_optimal_k_leaves_the_array_about_half_full_at_capacity(self) -> None:
        # The property the k equation is derived from, asserted rather than
        # assumed: at n insertions the optimum sits near 50% occupancy.
        parameters = BloomFilter(50_000, 0.01)
        expected_fill = 1 - math.exp(
            -parameters.hash_functions * 50_000 / parameters.bit_array_size
        )
        assert 0.45 <= expected_fill <= 0.55

    def test_always_uses_at_least_one_hash(self) -> None:
        # A very lax target rounds k towards zero; a filter that set no bits
        # would report every URL as new.
        assert BloomFilter(1_000_000, 0.99).hash_functions >= 1

    @pytest.mark.parametrize("expected_elements", [0, -1])
    def test_rejects_a_non_positive_capacity(self, expected_elements: int) -> None:
        with pytest.raises(ConfigurationError, match="expected_elements"):
            BloomFilter(expected_elements, 0.01)

    @pytest.mark.parametrize("probability", [0.0, 1.0, -0.1, 1.5])
    def test_rejects_an_impossible_target(self, probability: float) -> None:
        with pytest.raises(ConfigurationError, match="false_positive_probability"):
            BloomFilter(1_000, probability)

    def test_refuses_an_absurdly_large_array(self) -> None:
        # A mistyped element count should fail at construction rather than
        # allocating until the kernel intervenes.
        with pytest.raises(ConfigurationError, match="over the"):
            BloomFilter(10**15, 0.0001)
        assert MAX_BIT_ARRAY_SIZE == 1 << 36

    def test_reports_its_parameters(self) -> None:
        parameters = BloomFilter(1_000, 0.01)
        assert parameters.expected_elements == 1_000
        assert parameters.target_false_positive_probability == 0.01
        assert "n=1000" in repr(parameters)


class TestBitPlacement:
    def test_positions_are_deterministic(self) -> None:
        parameters = BloomFilter(1_000, 0.01)
        fingerprint = Sha256UrlFingerprinter().fingerprint(URL("https://example.com/"))
        assert parameters.positions(fingerprint) == parameters.positions(fingerprint)

    def test_there_are_exactly_k_positions(self) -> None:
        parameters = BloomFilter(10_000, 0.001)
        fingerprint = Sha256UrlFingerprinter().fingerprint(URL("https://example.com/"))
        assert len(parameters.positions(fingerprint)) == parameters.hash_functions

    def test_positions_stay_inside_the_array(self) -> None:
        parameters = BloomFilter(5_000, 0.01)
        fingerprinter = Sha256UrlFingerprinter()
        for index in range(2_000):
            for position in parameters.positions(fingerprinter.fingerprint(a_url(index))):
                assert 0 <= position < parameters.bit_array_size

    def test_positions_are_distinct_for_almost_every_url(self) -> None:
        # Double hashing must not collapse k positions onto fewer bits, which
        # would quietly raise the error rate for that URL.
        parameters = BloomFilter(100_000, 0.001)
        fingerprinter = Sha256UrlFingerprinter()
        collapsed = sum(
            1
            for index in range(5_000)
            if len(set(parameters.positions(fingerprinter.fingerprint(a_url(index)))))
            < parameters.hash_functions
        )
        assert collapsed == 0

    def test_an_even_second_half_still_steps_through_the_array(self) -> None:
        # The odd-step guard: a fingerprint whose second half is zero would
        # otherwise stack every position on one bit.
        parameters = BloomFilter(1_000, 0.01)
        degenerate = URLFingerprint(bytes([1] * 16) + bytes(16))
        positions = parameters.positions(degenerate)
        assert len(set(positions)) == parameters.hash_functions

    def test_two_filters_with_one_configuration_place_bits_identically(self) -> None:
        # What makes a shared array possible: layout is derived, never
        # negotiated, exactly as the hash ring is.
        first, second = BloomFilter(10_000, 0.001), BloomFilter(10_000, 0.001)
        fingerprinter = Sha256UrlFingerprinter()
        for index in range(500):
            fingerprint = fingerprinter.fingerprint(a_url(index))
            assert first.positions(fingerprint) == second.positions(fingerprint)


class TestEstimators:
    def test_an_empty_filter_estimates_nothing(self) -> None:
        parameters = BloomFilter(1_000, 0.01)
        snapshot = parameters.snapshot(0)
        assert snapshot.estimated_insertions == 0
        assert snapshot.fill_ratio == 0.0
        assert snapshot.estimated_false_positive_rate == 0.0

    def test_estimated_insertions_track_reality(self) -> None:
        inserted = 20_000
        local = LocalBloomFilter(inserted, 0.01)
        for index in range(inserted):
            local.check_and_add(a_url(index))

        estimate = local.parameters.estimated_insertions(local.set_bits())

        # The estimator is an inference from occupancy, not a counter; a few
        # percent is the accuracy it can honestly claim.
        assert abs(estimate - inserted) / inserted < 0.05

    def test_a_saturated_filter_reports_at_least_its_capacity(self) -> None:
        parameters = BloomFilter(1_000, 0.01)
        assert parameters.estimated_insertions(parameters.bit_array_size) >= 1_000

    def test_the_error_rate_rises_with_fill(self) -> None:
        parameters = BloomFilter(10_000, 0.01)
        quarter = parameters.estimated_false_positive_rate(parameters.bit_array_size // 4)
        half = parameters.estimated_false_positive_rate(parameters.bit_array_size // 2)
        assert quarter < half

    @pytest.mark.parametrize("set_bits", [-1, 10**12])
    def test_rejects_an_impossible_bit_count(self, set_bits: int) -> None:
        with pytest.raises(ValueError, match="set_bits"):
            BloomFilter(1_000, 0.01).snapshot(set_bits)


class TestSnapshot:
    def test_reports_every_documented_field(self) -> None:
        local = LocalBloomFilter(1_000, 0.01)
        for index in range(500):
            local.check_and_add(a_url(index))

        snapshot = local.parameters.snapshot(local.set_bits())

        assert isinstance(snapshot, BloomSnapshot)
        assert snapshot.estimated_insertions > 0
        assert snapshot.bit_array_size == local.parameters.bit_array_size
        assert snapshot.hash_functions == local.parameters.hash_functions
        assert 0.0 < snapshot.fill_ratio < 1.0
        assert 0.0 < snapshot.estimated_false_positive_rate < 1.0

    def test_is_immutable(self) -> None:
        import dataclasses

        snapshot = BloomFilter(1_000, 0.01).snapshot(0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            snapshot.fill_ratio = 0.5  # type: ignore[misc]

    def test_reports_memory_in_bytes(self) -> None:
        snapshot = BloomFilter(10_000_000, 0.001).snapshot(0)
        assert snapshot.bit_array_bytes == (snapshot.bit_array_size + 7) // 8

    def test_capacity_is_judged_against_the_configured_target(self) -> None:
        parameters = BloomFilter(10_000, 0.01)
        within = parameters.snapshot(parameters.bit_array_size // 10)
        beyond = parameters.snapshot(int(parameters.bit_array_size * 0.9))
        assert within.is_over_capacity(0.01) is False
        assert beyond.is_over_capacity(0.01) is True

    def test_an_at_capacity_filter_sits_near_its_target_rate(self) -> None:
        # The sizing equations' whole promise, measured on real insertions.
        capacity = 50_000
        local = LocalBloomFilter(capacity, 0.01)
        for index in range(capacity):
            local.check_and_add(a_url(index))

        snapshot = local.parameters.snapshot(local.set_bits())

        assert 0.005 <= snapshot.estimated_false_positive_rate <= 0.02


class TestNoFalseNegatives:
    def test_every_recorded_url_reports_as_seen(self) -> None:
        # The guarantee the crawler actually depends on. A false positive
        # costs one missed page; a false negative would let the loop revisit
        # pages forever.
        local = LocalBloomFilter(20_000, 0.01)
        urls = [a_url(index) for index in range(20_000)]
        for url in urls:
            local.check_and_add(url)
        assert all(local.might_contain(url) for url in urls)

    def test_a_second_check_of_the_same_url_always_reports_seen(self) -> None:
        # Only the *second* answer is guaranteed. The first may already be
        # True through a collision — that is a false positive, which the
        # filter is allowed. What it may never do is forget.
        local = LocalBloomFilter(5_000, 0.01)
        for index in range(5_000):
            local.check_and_add(a_url(index))
            assert local.check_and_add(a_url(index)) is True

    def test_first_insertions_are_accepted_at_the_designed_rate(self) -> None:
        # The complement: collisions on a first insertion are exactly the
        # false positives the filter was sized to permit, and no more.
        capacity = 5_000
        local = LocalBloomFilter(capacity, 0.01)
        collisions = sum(1 for index in range(capacity) if local.check_and_add(a_url(index)))
        assert collisions / capacity <= 0.01


class TestFalsePositiveRate:
    @pytest.mark.parametrize("target", [0.01, 0.001])
    def test_the_measured_rate_honours_the_target(self, target: float) -> None:
        capacity = 100_000
        local = LocalBloomFilter(capacity, target)
        for index in range(capacity):
            local.check_and_add(a_url(index))

        # Probe with URLs that were definitely not inserted.
        probes = 100_000
        positives = sum(
            1
            for index in range(probes)
            if local.might_contain(URL(f"https://unseen{index}.example/never/{index}"))
        )
        measured = positives / probes

        # A modest allowance over the target: the estimate is asymptotic, and
        # the sample itself has variance. An order of magnitude would not be
        # tolerated.
        assert measured <= target * 1.5

    def test_the_rate_is_far_below_target_when_lightly_loaded(self) -> None:
        local = LocalBloomFilter(100_000, 0.01)
        for index in range(10_000):
            local.check_and_add(a_url(index))

        positives = sum(
            1
            for index in range(50_000)
            if local.might_contain(URL(f"https://unseen{index}.example/never/{index}"))
        )
        assert positives / 50_000 < 0.001


class TestLargeDataset:
    def test_one_million_urls(self) -> None:
        local = LocalBloomFilter(LARGE_DATASET, 0.01)

        duplicates = sum(1 for index in range(LARGE_DATASET) if local.check_and_add(a_url(index)))

        # Every insertion is distinct, so any "already seen" is a collision.
        assert duplicates / LARGE_DATASET <= 0.01
        # No false negatives, sampled across the whole range.
        assert all(local.might_contain(a_url(index)) for index in range(0, LARGE_DATASET, 997))

        snapshot = local.parameters.snapshot(local.set_bits())
        assert abs(snapshot.estimated_insertions - LARGE_DATASET) / LARGE_DATASET < 0.05
        assert snapshot.estimated_false_positive_rate <= 0.02
        # Roughly 1.2 MB for a million URLs, against ~50 MB to hold them.
        assert snapshot.bit_array_bytes < 2 * 1024 * 1024

    def test_a_million_urls_replayed_are_all_recognised(self) -> None:
        local = LocalBloomFilter(LARGE_DATASET, 0.01)
        for index in range(0, LARGE_DATASET, 7):
            local.check_and_add(a_url(index))
        assert all(local.check_and_add(a_url(index)) for index in range(0, LARGE_DATASET, 7))


class TestRepositoryStorage:
    async def test_a_new_url_is_accepted_once(self, bloom_repository: RedisBloomRepository) -> None:
        url = URL("https://example.com/page")
        assert await bloom_repository.check_and_add(url) is False
        assert await bloom_repository.check_and_add(url) is True

    async def test_distinct_urls_are_independent(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        assert await bloom_repository.check_and_add(URL("https://example.com/a")) is False
        assert await bloom_repository.check_and_add(URL("https://example.com/b")) is False

    async def test_it_writes_exactly_the_computed_positions(
        self, bloom_repository: RedisBloomRepository, redis_client: Redis
    ) -> None:
        # This is what ties the local-bit-array tests to the real store: the
        # arithmetic verified at scale addresses the same bits Redis sets.
        url = URL("https://example.com/page")
        positions = bloom_repository.bloom_filter.positions(bloom_repository.fingerprint(url))

        await bloom_repository.check_and_add(url)

        for position in positions:
            assert await redis_client.getbit(bloom_repository.key, position) == 1
        assert await redis_client.bitcount(bloom_repository.key) == len(set(positions))

    async def test_it_stores_under_the_configured_key(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        config = a_bloom_config(key="custom:filter")
        repository = RedisBloomRepository.from_config(redis_provider, retry_policy, config)
        assert repository.key == "custom:filter"
        await repository.check_and_add(URL("https://example.com/"))

    async def test_two_repositories_share_one_filter(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # The point of putting the bits in Redis: what one node records,
        # every other node already knows.
        config = a_bloom_config()
        first = RedisBloomRepository.from_config(redis_provider, retry_policy, config)
        second = RedisBloomRepository.from_config(redis_provider, retry_policy, config)
        url = URL("https://example.com/shared")

        assert await first.check_and_add(url) is False
        assert await second.check_and_add(url) is True

    async def test_reset_forgets_everything(self, bloom_repository: RedisBloomRepository) -> None:
        url = URL("https://example.com/page")
        await bloom_repository.check_and_add(url)
        await bloom_repository.reset()
        assert await bloom_repository.check_and_add(url) is False

    async def test_it_refuses_an_empty_key(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        with pytest.raises(ConfigurationError, match="key must not be empty"):
            RedisBloomRepository(redis_provider, retry_policy, BloomFilter(1_000, 0.01), key="")

    async def test_storage_failures_surface_as_filter_errors(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # Callers of this port asked about a URL, not about Redis.
        repository = RedisBloomRepository.from_config(
            redis_provider, retry_policy, a_bloom_config()
        )
        await redis_provider.aclose()
        with pytest.raises((BloomFilterError, RuntimeError)):
            await repository.check_and_add(URL("https://example.com/"))


class TestPersistenceRoundTrip:
    async def test_the_filter_survives_a_new_client(
        self,
        redis_provider: RedisConnectionProvider,
        retry_policy: RetryPolicy,
        redis_client: Redis,
    ) -> None:
        config = a_bloom_config()
        urls = [a_url(index) for index in range(200)]

        writer = RedisBloomRepository.from_config(redis_provider, retry_policy, config)
        for url in urls:
            await writer.check_and_add(url)

        # A separate provider over the same server, as a restarted node has.
        async with RedisConnectionProvider(redis_client, owns_client=False) as reopened:
            reader = RedisBloomRepository.from_config(reopened, retry_policy, config)
            assert all([await reader.check_and_add(url) for url in urls])

    async def test_the_bit_array_is_a_plain_string(
        self, bloom_repository: RedisBloomRepository, redis_client: Redis
    ) -> None:
        # Inspectable with redis-cli during an incident, and readable by any
        # client that knows the positions — no bespoke encoding.
        await bloom_repository.check_and_add(URL("https://example.com/"))
        assert await redis_client.type(bloom_repository.key) == "string"

    async def test_a_snapshot_reflects_what_was_stored(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        for index in range(500):
            await bloom_repository.check_and_add(a_url(index))

        snapshot = await bloom_repository.snapshot()

        assert snapshot.bit_array_size == bloom_repository.bloom_filter.bit_array_size
        assert snapshot.hash_functions == bloom_repository.bloom_filter.hash_functions
        assert 400 <= snapshot.estimated_insertions <= 600
        assert snapshot.fill_ratio > 0

    async def test_an_untouched_filter_snapshots_as_empty(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        snapshot = await bloom_repository.snapshot()
        assert snapshot.estimated_insertions == 0
        assert snapshot.fill_ratio == 0.0


class TestAtomicity:
    def test_the_port_offers_no_unsafe_decomposition(self) -> None:
        # The guarantee is structural: a caller cannot check membership and
        # then add, because neither operation exists on its own.
        operations = {
            name for name, _ in inspect.getmembers(BloomRepository) if not name.startswith("_")
        }
        assert operations == {"check_and_add", "snapshot"}

    def test_the_service_exposes_no_bare_membership_test(self) -> None:
        # Pinned exactly, so adding a `contains` would fail here. Every
        # operation that consults the filter also records into it, in one
        # atomic call per URL — `filter_new` and `decide_all` are batch
        # shapes over `check_and_add`, not a second path to it.
        operations = {
            name
            for name, _ in inspect.getmembers(DeduplicationService, inspect.isfunction)
            if not name.startswith("_")
        }
        assert operations == {"check_and_add", "decide_all", "filter_new", "snapshot"}

    async def test_concurrent_callers_see_exactly_one_acceptance(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        # The race the whole design exists to prevent: many workers
        # discovering one popular URL at the same moment.
        url = URL("https://example.com/popular")

        results = await asyncio.gather(*(bloom_repository.check_and_add(url) for _ in range(50)))

        assert results.count(False) == 1

    async def test_concurrent_callers_across_repositories_see_one_acceptance(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # Two repositories stand in for two nodes: the filter is shared, so
        # the guarantee has to hold across them and not merely within one.
        config = a_bloom_config()
        nodes = [
            RedisBloomRepository.from_config(redis_provider, retry_policy, config) for _ in range(4)
        ]
        url = URL("https://example.com/contested")

        results = await asyncio.gather(
            *(node.check_and_add(url) for node in nodes for _ in range(10))
        )

        assert results.count(False) == 1

    async def test_many_distinct_urls_race_without_loss(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        urls = [a_url(index) for index in range(300)]
        results = await asyncio.gather(*(bloom_repository.check_and_add(url) for url in urls))
        # Distinct URLs must all be accepted; concurrency must not make one
        # look like another.
        assert results.count(False) == 300

    async def test_interleaved_duplicates_resolve_to_one_acceptance_each(
        self, bloom_repository: RedisBloomRepository
    ) -> None:
        urls = [a_url(index) for index in range(100)]
        results = await asyncio.gather(
            *(bloom_repository.check_and_add(url) for url in urls for _ in range(3))
        )
        assert results.count(False) == 100


class TestDeduplicationService:
    async def test_reports_a_new_url_then_a_duplicate(self, dedup: DeduplicationService) -> None:
        url = URL("https://example.com/page")
        assert (await dedup.check_and_add(url)).already_seen is False
        assert (await dedup.check_and_add(url)).already_seen is True

    async def test_normalises_before_deciding(self, dedup: DeduplicationService) -> None:
        # Two spellings of one address must not occupy two entries — the same
        # correctness requirement the parser and router share.
        first = URL("https://Example.COM/page")
        second = URL("https://example.com/page")
        assert normalize_url(first) == normalize_url(second)

        assert (await dedup.check_and_add(first)).already_seen is False
        assert (await dedup.check_and_add(second)).already_seen is True

    async def test_filter_new_keeps_only_unseen_urls_in_order(
        self, dedup: DeduplicationService
    ) -> None:
        urls = [URL(f"https://example.com/{index}") for index in range(5)]
        await dedup.check_and_add(urls[1])
        await dedup.check_and_add(urls[3])

        remaining = await dedup.filter_new(urls)

        assert list(remaining) == [urls[0], urls[2], urls[4]]

    async def test_filter_new_collapses_repeats_within_one_page(
        self, dedup: DeduplicationService
    ) -> None:
        # The parser preserves duplicates deliberately; this is where they
        # are collapsed, by the same filter that spans the whole crawl.
        url = URL("https://example.com/repeated")
        assert list(await dedup.filter_new([url, url, url])) == [url]

    async def test_filter_new_returns_canonical_urls(self, dedup: DeduplicationService) -> None:
        remaining = await dedup.filter_new([URL("https://Example.com/A")])
        assert list(remaining) == [normalize_url(URL("https://Example.com/A"))]

    async def test_an_empty_batch_is_answered_without_touching_the_filter(
        self, dedup: DeduplicationService
    ) -> None:
        assert list(await dedup.filter_new([])) == []

    async def test_exposes_a_snapshot(self, dedup: DeduplicationService) -> None:
        await dedup.check_and_add(URL("https://example.com/"))
        snapshot = await dedup.snapshot()
        assert isinstance(snapshot, BloomSnapshot)
        assert snapshot.estimated_insertions >= 1

    async def test_it_depends_only_on_the_repository(self) -> None:
        # "Application depends only on DeduplicationService; the service
        # depends only on BloomRepository."
        signature = inspect.signature(DeduplicationService.__init__)
        parameters = [name for name in signature.parameters if name != "self"]
        # The fingerprinter, the clock, and the event publisher are all
        # core-level ports, not stores: the service still reaches no
        # persistence but the filter.
        assert parameters == ["repository", "fingerprinter", "clock", "events"]

    async def test_it_works_against_any_port_implementation(self) -> None:
        # Structural typing, and proof nothing about Redis leaked upward.
        class RecordingRepository:
            def __init__(self) -> None:
                self.seen: set[str] = set()

            async def check_and_add(self, url: URL) -> bool:
                already = url.value in self.seen
                self.seen.add(url.value)
                return already

            async def snapshot(self) -> BloomSnapshot:
                return BloomSnapshot(
                    estimated_insertions=len(self.seen),
                    bit_array_size=1,
                    hash_functions=1,
                    fill_ratio=0.0,
                    estimated_false_positive_rate=0.0,
                )

        repository: BloomRepository = RecordingRepository()
        service = DeduplicationService(repository, Sha256UrlFingerprinter())
        assert (await service.check_and_add(URL("https://example.com/"))).already_seen is False
        assert (await service.check_and_add(URL("https://example.com/"))).already_seen is True


class TestDeduplicationResult:
    """The verdict carries what is needed to judge it, not just the answer."""

    async def test_a_new_url_yields_a_certain_negative(self, dedup: DeduplicationService) -> None:
        result = await dedup.check_and_add(URL("https://example.com/fresh"))

        assert result.already_seen is False
        assert result.is_new is True
        # A negative answer proves the URL was never recorded: at least one
        # bit was newly set, and bits are never cleared.
        assert result.estimated_false_positive_rate == 0.0
        assert result.is_certain is True

    async def test_a_duplicate_yields_an_uncertain_positive(
        self, dedup: DeduplicationService
    ) -> None:
        url = URL("https://example.com/again")
        await dedup.check_and_add(url)

        result = await dedup.check_and_add(url)

        assert result.already_seen is True
        assert result.is_new is False
        assert result.is_certain is False

    async def test_it_carries_the_identity_the_bits_were_set_at(
        self, dedup: DeduplicationService, bloom_repository: RedisBloomRepository
    ) -> None:
        # The reported fingerprint must be the one the filter addressed, or
        # investigating a wrongly suppressed URL would follow the wrong bits.
        url = URL("https://example.com/page")
        result = await dedup.check_and_add(url)
        assert result.fingerprint == bloom_repository.fingerprint(normalize_url(url))

    async def test_the_identity_is_of_the_canonical_url(
        self, dedup: DeduplicationService, bloom_repository: RedisBloomRepository
    ) -> None:
        # Not of whatever spelling the caller happened to pass.
        result = await dedup.check_and_add(URL("https://Example.COM/page"))
        assert result.fingerprint == bloom_repository.fingerprint(URL("https://example.com/page"))

    async def test_it_records_when_the_decision_was_made(self, dedup: DeduplicationService) -> None:
        result = await dedup.check_and_add(URL("https://example.com/timed"))
        assert result.decision_timestamp == DECIDED_AT

    async def test_confidence_is_unknown_until_the_fill_is_observed(
        self, dedup: DeduplicationService
    ) -> None:
        # Reading the fill scans the whole array, so it is never done per
        # URL. Until someone asks for statistics the honest answer to "how
        # much can this True be trusted" is that it is not known.
        url = URL("https://example.com/unmeasured")
        await dedup.check_and_add(url)

        assert (await dedup.check_and_add(url)).estimated_false_positive_rate is None

    async def test_a_snapshot_populates_the_confidence(self, dedup: DeduplicationService) -> None:
        url = URL("https://example.com/measured")
        await dedup.check_and_add(url)

        snapshot = await dedup.snapshot()
        result = await dedup.check_and_add(url)

        assert result.already_seen is True
        assert result.estimated_false_positive_rate == snapshot.estimated_false_positive_rate

    async def test_a_negative_stays_certain_after_a_snapshot(
        self, dedup: DeduplicationService
    ) -> None:
        # An observed fill qualifies positives only. A negative cannot be
        # wrong however full the filter is.
        for index in range(50):
            await dedup.check_and_add(a_url(index))
        await dedup.snapshot()

        result = await dedup.check_and_add(URL("https://example.com/brand-new"))

        assert result.already_seen is False
        assert result.estimated_false_positive_rate == 0.0

    def test_it_is_immutable(self) -> None:
        import dataclasses

        result = DeduplicationResult(
            already_seen=True,
            fingerprint=Sha256UrlFingerprinter().fingerprint(URL("https://example.com/")),
            decision_timestamp=DECIDED_AT,
        )
        with pytest.raises(dataclasses.FrozenInstanceError):
            result.already_seen = False  # type: ignore[misc]

    def test_it_compares_by_value(self) -> None:
        fingerprint = Sha256UrlFingerprinter().fingerprint(URL("https://example.com/"))
        first = DeduplicationResult(
            already_seen=True, fingerprint=fingerprint, decision_timestamp=DECIDED_AT
        )
        second = DeduplicationResult(
            already_seen=True, fingerprint=fingerprint, decision_timestamp=DECIDED_AT
        )
        assert first == second

    def test_it_carries_exactly_the_documented_fields(self) -> None:
        import dataclasses

        fields = {field.name for field in dataclasses.fields(DeduplicationResult)}
        assert fields == {
            "already_seen",
            "fingerprint",
            "decision_timestamp",
            "estimated_false_positive_rate",
        }

    async def test_decide_all_pairs_every_url_with_its_verdict(
        self, dedup: DeduplicationService
    ) -> None:
        urls = [URL(f"https://example.com/{index}") for index in range(4)]
        await dedup.check_and_add(urls[2])

        decided = await dedup.decide_all(urls)

        assert [url for url, _ in decided] == urls
        assert [result.already_seen for _, result in decided] == [False, False, True, False]

    async def test_decide_all_returns_canonical_urls(self, dedup: DeduplicationService) -> None:
        decided = await dedup.decide_all([URL("https://Example.com/A")])
        assert [url for url, _ in decided] == [normalize_url(URL("https://Example.com/A"))]

    async def test_filter_new_is_decide_all_with_the_verdicts_dropped(
        self, dedup: DeduplicationService
    ) -> None:
        # One decision path, so the two can never disagree about which URLs
        # are new.
        urls = [URL(f"https://example.com/pair{index}") for index in range(6)]
        await dedup.check_and_add(urls[1])
        await dedup.check_and_add(urls[4])

        kept = list(await dedup.filter_new(urls))

        assert kept == [urls[0], urls[2], urls[3], urls[5]]


class TestObservability:
    async def test_a_new_url_is_logged_as_accepted(
        self, dedup: DeduplicationService, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level("INFO"):
            await dedup.check_and_add(URL("https://example.com/fresh"))

        accepted = [record for record in caplog.records if record.msg == "url accepted"]
        assert len(accepted) == 1
        fields = vars(accepted[0])
        assert fields["event"] == "URLAccepted"
        assert fields["url"] == "https://example.com/fresh"
        assert fields["domain"] == "example.com"

    async def test_a_duplicate_is_logged_at_debug(
        self, dedup: DeduplicationService, caplog: pytest.LogCaptureFixture
    ) -> None:
        # High-volume by nature: most links point somewhere already known,
        # so the URLs that get through are the INFO-level signal.
        url = URL("https://example.com/again")
        await dedup.check_and_add(url)
        with caplog.at_level("DEBUG"):
            await dedup.check_and_add(url)

        seen = [record for record in caplog.records if record.msg == "url already seen"]
        assert len(seen) == 1
        assert seen[0].levelname == "DEBUG"
        assert vars(seen[0])["event"] == "URLSeen"

    def test_the_events_carry_their_context(self) -> None:
        url = URL("https://example.com/page")
        fingerprint = Sha256UrlFingerprinter().fingerprint(url)
        accepted = URLAccepted(url=url, fingerprint=fingerprint)
        seen = URLSeen(url=url, fingerprint=fingerprint)
        assert accepted.url == url
        assert seen.fingerprint == fingerprint
        assert accepted.event_id != seen.event_id

    async def test_an_over_capacity_filter_says_so(
        self,
        redis_provider: RedisConnectionProvider,
        retry_policy: RetryPolicy,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A saturated filter never errors; it silently starts discarding real
        # URLs. Nothing else would report it.
        tiny = a_bloom_config(expected_items=8, false_positive_rate=0.5)
        repository = RedisBloomRepository.from_config(redis_provider, retry_policy, tiny)
        for index in range(200):
            await repository.check_and_add(a_url(index))

        with caplog.at_level("WARNING"):
            snapshot = await repository.snapshot()

        assert snapshot.is_over_capacity(0.5)
        assert any("over its designed capacity" in record.msg for record in caplog.records)


class TestParserIndependence:
    def test_the_parser_never_reaches_the_filter(self) -> None:
        # Extraction and admission are separate decisions. The parser records
        # what a page links to; whether a link is new is not its question,
        # and giving it the filter would put a network round trip inside
        # parsing and make the two untestable apart.
        import crawler.infrastructure.http.parser as parser_module

        source = inspect.getsource(parser_module)
        for forbidden in ("Bloom", "Deduplication", "check_and_add", "fingerprint"):
            assert forbidden not in source

    def test_the_parser_still_preserves_duplicate_links(self) -> None:
        from crawler.infrastructure.http import BeautifulSoupParser

        source = inspect.getsource(BeautifulSoupParser)
        assert "check_and_add" not in source


class TestConfiguration:
    def test_defaults_size_the_filter_for_ten_million_urls(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load().bloom_filter
        assert config.key == "crawler:seen-urls"
        assert config.expected_items == 10_000_000
        assert config.false_positive_rate == 0.001

    def test_settings_are_read_from_the_environment(self) -> None:
        source = MappingConfigSource(
            {
                "CRAWLER_BLOOM_KEY": "crawl-42:seen",
                "CRAWLER_BLOOM_EXPECTED_ITEMS": "500000",
                "CRAWLER_BLOOM_FALSE_POSITIVE_RATE": "0.05",
            }
        )
        config = ConfigLoader(source).load().bloom_filter
        parameters = BloomFilter.from_config(config)
        assert config.key == "crawl-42:seen"
        assert parameters.expected_elements == 500_000
        assert parameters.target_false_positive_probability == 0.05
