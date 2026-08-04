"""The :class:`BloomSnapshot` model."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True, kw_only=True)
class BloomSnapshot:
    """An immutable point-in-time view of the seen-URL filter.

    A Bloom filter cannot be asked what it contains, only whether it might
    contain something — so a snapshot reports *estimates* derived from how
    many bits are set, not counts read from a ledger. That is deliberate:
    keeping a separate insertion counter would create a second source of
    truth that could drift from the bits, and the bits are what actually
    decide the answers.

    The figure worth watching is :attr:`estimated_false_positive_rate`. It
    rises as the filter fills, and once it passes the rate the filter was
    sized for, the filter is over capacity and is silently discarding real
    URLs as duplicates. Nothing fails when that happens, which is exactly why
    it has to be visible.

    Attributes:
        estimated_insertions: How many distinct URLs the bit pattern implies
            have been recorded. Approximate by nature — two insertions can
            set overlapping bits — and it undercounts as the filter fills.
        bit_array_size: Total bits in the filter, fixed at construction.
        hash_functions: Bit positions each URL sets.
        fill_ratio: Set bits as a fraction of :attr:`bit_array_size`, in
            ``[0.0, 1.0]``.
        estimated_false_positive_rate: Probability that an unseen URL is
            currently reported as seen, given the observed fill.
    """

    estimated_insertions: int
    bit_array_size: int
    hash_functions: int
    fill_ratio: float
    estimated_false_positive_rate: float

    @property
    def bit_array_bytes(self) -> int:
        """Memory the bit array occupies once fully populated."""
        return (self.bit_array_size + 7) // 8

    def is_over_capacity(self, target_false_positive_rate: float) -> bool:
        """Return whether the filter has exceeded the rate it was sized for.

        The honest saturation signal. A Bloom filter degrades continuously
        rather than failing, so "full" is a threshold someone has to choose,
        and the only defensible one is the rate the filter was built to hold.
        """
        return self.estimated_false_positive_rate > target_false_positive_rate
