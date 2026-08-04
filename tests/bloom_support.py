"""Helpers for the deduplication tests.

The scale tests here run against a local ``bytearray`` rather than Redis, and
that is a deliberate choice rather than a shortcut. A Bloom filter's
false-positive behaviour only becomes measurable at millions of insertions,
and it is a property of the *bit placement*, not of where the bits are kept:
the array that :class:`~crawler.infrastructure.persistence.BloomFilter`
addresses is the same array whether it is a Python buffer or a Redis string.

So the properties are split, and both halves are tested:

- the mathematics — sizing, placement, and the achieved error rate — is
  verified here at a scale no integration test could reach;
- and a separate test asserts that the Redis repository sets exactly the
  positions the filter computes, which is what ties the two together.

Testing the error rate through a million Redis round trips would measure the
same arithmetic far more slowly, and prove nothing extra.
"""

from crawler.core.config import BloomFilterConfig
from crawler.core.value_objects import URL
from crawler.infrastructure.hashing import Sha256UrlFingerprinter
from crawler.infrastructure.persistence import BloomFilter


def a_bloom_config(
    *,
    key: str = "test:seen-urls",
    expected_items: int = 10_000,
    false_positive_rate: float = 0.01,
) -> BloomFilterConfig:
    """Return Bloom settings sized small enough for an integration test."""
    return BloomFilterConfig(
        key=key,
        expected_items=expected_items,
        false_positive_rate=false_positive_rate,
    )


class LocalBitArray:
    """An in-process bit array addressed exactly as the Redis one is.

    Mirrors ``SETBIT``/``GETBIT`` semantics — bit 0 is the most significant
    bit of byte 0 — so a position computed by ``BloomFilter`` lands on the
    same bit here as it would in Redis. ``test_bloom.py`` pins that
    equivalence rather than assuming it.
    """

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
        # int.bit_count over one big integer is far quicker than summing
        # per-byte popcounts in Python, which matters at 18 MB.
        return int.from_bytes(self._bits, "big").bit_count()


class LocalBloomFilter:
    """A complete Bloom filter over :class:`LocalBitArray`.

    Uses the shipped :class:`BloomFilter` for every decision it makes — the
    sizing, the positions, the estimators — so what is measured here is the
    production algorithm, with only the storage substituted.
    """

    __slots__ = ("_bits", "_filter", "_fingerprinter")

    def __init__(self, expected_elements: int, false_positive_probability: float) -> None:
        self._filter = BloomFilter(expected_elements, false_positive_probability)
        self._bits = LocalBitArray(self._filter.bit_array_size)
        self._fingerprinter = Sha256UrlFingerprinter()

    @property
    def parameters(self) -> BloomFilter:
        """The sizing parameters in use."""
        return self._filter

    def check_and_add(self, url: URL) -> bool:
        """Record ``url`` and report whether every bit was already set."""
        positions = self._filter.positions(self._fingerprinter.fingerprint(url))
        already_seen = True
        for position in positions:
            if self._bits.get(position) == 0:
                already_seen = False
            self._bits.set(position)
        return already_seen

    def might_contain(self, url: URL) -> bool:
        """Return whether every bit for ``url`` is set, without recording it."""
        positions = self._filter.positions(self._fingerprinter.fingerprint(url))
        return all(self._bits.get(position) == 1 for position in positions)

    def set_bits(self) -> int:
        """Return how many bits are currently set."""
        return self._bits.count()


def a_url(index: int) -> URL:
    """Return a distinct, realistic URL for ``index``."""
    return URL(f"https://site{index % 997}.example/path/{index}?q={index}")
