"""Bloom filter sizing and bit placement.

Pure arithmetic. This class holds no bits and performs no I/O: it answers
"how big should the array be", "how many positions per element", and "which
positions does this fingerprint occupy". Where those bits actually live is
:class:`~crawler.infrastructure.persistence.RedisBloomRepository`'s problem,
and separating the two is what lets the mathematics be tested exhaustively
against a local ``bytearray`` at a scale no integration test could reach.

**Why a Bloom filter rather than a set of URLs.** A crawl of ten million
pages holding its seen-URLs as strings needs gigabytes, shared across every
node, consulted on every discovered link. The same set as a Bloom filter
sized for a 0.1% error rate is ~18 MB — roughly two bytes per URL, regardless
of how long the URLs are. That compression is bought by giving up two things:
the filter cannot enumerate what it holds, and it cannot be asked a question
it always answers correctly.

**Why it is probabilistic, and in which direction.** Every element sets *k*
bits. Bits are shared, so a URL never inserted can find all *k* of its bits
already set by other insertions and be reported as seen. The error is
therefore strictly one-sided:

- **False positive** — possible. A new URL is called a duplicate and is not
  crawled. Cost: one page missed.
- **False negative** — impossible. Bits are only ever set, never cleared, so
  a recorded URL always reports as seen. Cost: none, because it cannot
  happen.

That asymmetry is the whole reason this structure is acceptable here. A
crawler that occasionally skips a page is doing its job slightly less
completely; a crawler that re-queues pages it has already fetched loops
forever. The uncertainty is spent on the harmless side.

**The sizing equations.** For *n* expected elements and a target false
positive probability *p*, the optimal bit array size *m* and hash count *k*
are::

    m = ceil( -n * ln(p) / (ln 2)^2 )
    k = round( (m / n) * ln 2 )

*m* comes from minimising memory subject to the error target; *k* from
minimising the error for a given *m*. The optimum *k* is the value that
leaves the array almost exactly half full at *n* insertions — more hashes set
more bits and fill it faster, fewer leave too much of the array unused, and
the balance point is where each additional bit is as likely to help as to
hurt.

Given actual fill, the achieved error rate and the implied insertion count
are recovered by inverting the same model::

    fill        = X / m                       (X = set bits)
    p_current   = fill ** k
    n_estimated = -(m / k) * ln(1 - fill)

The last is worth reading carefully: it is not a counter, it is an inference
from how much of the array is occupied. It undercounts as the filter fills,
because insertions increasingly land on bits that are already set.
"""

import math
from typing import Final, final

from crawler.core.config import BloomFilterConfig
from crawler.core.exceptions import ConfigurationError
from crawler.core.models import BloomSnapshot
from crawler.core.value_objects import URLFingerprint

#: ``ln 2``, which appears in both sizing equations.
_LN2: Final = math.log(2)

#: Refuse to build an array larger than this. At 8 GiB of bits the intent is
#: almost certainly a mistyped element count, and failing at construction is
#: better than a node that allocates until the kernel stops it.
MAX_BIT_ARRAY_SIZE: Final = 1 << 36


@final
class BloomFilter:
    """Sizing parameters and bit placement for a seen-URL filter.

    Immutable once constructed. Two nodes given the same configuration
    compute identical parameters and identical positions, which is what lets
    them share one bit array without coordinating: the filter's layout is
    derived, never negotiated — the same rule the hash ring follows.
    """

    __slots__ = ("_bit_array_size", "_expected_elements", "_hash_functions", "_target_probability")

    def __init__(self, expected_elements: int, false_positive_probability: float) -> None:
        """Compute the optimal parameters for the requested capacity.

        Args:
            expected_elements: How many distinct URLs the filter is sized
                for. Exceeding it does not fail — it raises the error rate,
                which :meth:`snapshot` reports.
            false_positive_probability: Target error rate at that capacity,
                strictly between 0 and 1.

        Raises:
            ConfigurationError: If the inputs are out of range, or if the
                resulting array would exceed :data:`MAX_BIT_ARRAY_SIZE`.
        """
        if expected_elements < 1:
            raise ConfigurationError(
                f"bloom expected_elements must be >= 1, got {expected_elements}"
            )
        if not 0.0 < false_positive_probability < 1.0:
            raise ConfigurationError(
                "bloom false_positive_probability must be in (0, 1), "
                f"got {false_positive_probability}"
            )

        bits = math.ceil(-expected_elements * math.log(false_positive_probability) / (_LN2**2))
        if bits > MAX_BIT_ARRAY_SIZE:
            raise ConfigurationError(
                f"bloom filter would need {bits} bits, over the {MAX_BIT_ARRAY_SIZE} limit; "
                f"reduce expected_elements ({expected_elements}) or relax "
                f"false_positive_probability ({false_positive_probability})"
            )
        # At least one hash: rounding can reach zero for a very lax target,
        # and a filter that sets no bits would report everything as new.
        hashes = max(1, round((bits / expected_elements) * _LN2))

        self._expected_elements = expected_elements
        self._target_probability = false_positive_probability
        self._bit_array_size = bits
        self._hash_functions = hashes

    @classmethod
    def from_config(cls, config: BloomFilterConfig) -> "BloomFilter":
        """Build a filter sized by ``config``."""
        return cls(config.expected_items, config.false_positive_rate)

    @property
    def bit_array_size(self) -> int:
        """Total bits in the array (*m*)."""
        return self._bit_array_size

    @property
    def hash_functions(self) -> int:
        """Bit positions each element occupies (*k*)."""
        return self._hash_functions

    @property
    def expected_elements(self) -> int:
        """Capacity the filter was sized for (*n*)."""
        return self._expected_elements

    @property
    def target_false_positive_probability(self) -> float:
        """Error rate the filter was sized to hold at capacity (*p*)."""
        return self._target_probability

    @property
    def bit_array_bytes(self) -> int:
        """Memory the array occupies once fully populated."""
        return (self._bit_array_size + 7) // 8

    def positions(self, fingerprint: URLFingerprint) -> tuple[int, ...]:
        """Return the *k* bit positions ``fingerprint`` occupies.

        Uses double hashing — ``g_i(x) = h1(x) + i * h2(x) (mod m)`` — rather
        than *k* independent digests. Kirsch and Mitzenmacher showed this
        carries no asymptotic penalty in false-positive rate, and it turns
        *k* hash computations per URL into one: at ten hashes per URL and
        millions of URLs, that difference is the difference between hashing
        being negligible and being the bottleneck.

        ``h2`` is forced odd. The case that must not happen is a step
        congruent to zero, which would stack all *k* positions on one bit and
        give that URL an error rate of ``fill`` rather than ``fill ** k``;
        forcing the low bit rules it out. It also stops an even step from
        sharing the factor two with an even *m*, which would confine the walk
        to half the array. Both are rare, and both degrade silently rather
        than failing, which is why they are excluded by construction.
        """
        first, second = fingerprint.halves()
        step = second | 1
        size = self._bit_array_size
        return tuple((first + index * step) % size for index in range(self._hash_functions))

    def estimated_insertions(self, set_bits: int) -> int:
        """Return how many distinct elements ``set_bits`` implies.

        Inferred from occupancy rather than counted. Keeping a separate
        counter would be a second source of truth that could disagree with
        the bits, and the bits are what decide every answer.
        """
        self._require_valid(set_bits)
        if set_bits == 0:
            return 0
        fill = set_bits / self._bit_array_size
        if fill >= 1.0:
            # Every bit set: the estimator diverges, and the only honest
            # answer is "at least the capacity it was sized for".
            return self._expected_elements
        return round(-(self._bit_array_size / self._hash_functions) * math.log(1 - fill))

    def estimated_false_positive_rate(self, set_bits: int) -> float:
        """Return the error rate implied by ``set_bits``.

        The chance that *k* positions drawn from an array this full all land
        on bits that are already set.
        """
        self._require_valid(set_bits)
        return (set_bits / self._bit_array_size) ** self._hash_functions

    def snapshot(self, set_bits: int) -> BloomSnapshot:
        """Return the filter's state as implied by ``set_bits``."""
        self._require_valid(set_bits)
        return BloomSnapshot(
            estimated_insertions=self.estimated_insertions(set_bits),
            bit_array_size=self._bit_array_size,
            hash_functions=self._hash_functions,
            fill_ratio=set_bits / self._bit_array_size,
            estimated_false_positive_rate=self.estimated_false_positive_rate(set_bits),
        )

    def _require_valid(self, set_bits: int) -> None:
        if not 0 <= set_bits <= self._bit_array_size:
            raise ValueError(f"set_bits must be in 0..{self._bit_array_size}, got {set_bits}")

    def __repr__(self) -> str:
        return (
            f"BloomFilter(n={self._expected_elements}, p={self._target_probability}, "
            f"m={self._bit_array_size}, k={self._hash_functions})"
        )
