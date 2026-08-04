"""The :class:`DeduplicationResult` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.value_objects import URLFingerprint


@dataclass(frozen=True, slots=True, kw_only=True)
class DeduplicationResult:
    """The verdict on one URL, with the context needed to judge it.

    A bare ``bool`` answered the question but left no way to check the
    answer. This carries what an operator or a later stage needs when the
    verdict turns out to be wrong: *which identity* it was decided under, and
    *how much the verdict can be trusted*.

    That second part is not decoration. A Bloom filter's ``already_seen`` is
    a probabilistic claim, and its reliability changes over the life of a
    crawl — the same ``True`` means something different in a filter that is
    2% full and one that is 80% full. Returning the verdict without the rate
    that qualifies it invites every caller to treat a maybe as a certainty.

    Attributes:
        already_seen: Whether the URL had already been recorded. ``True``
            means it should not be crawled again.
        fingerprint: The identity the decision was made under. A URL wrongly
            suppressed can only be investigated through the bits it mapped
            to, and those follow from this.
        decision_timestamp: When the decision was made, in UTC. Distinct from
            when the URL was discovered: the gap between the two is how long
            a URL waited to be admitted.
        estimated_false_positive_rate: The probability that ``already_seen``
            is wrong.

            When ``already_seen`` is ``False`` this is exactly ``0.0``, and
            that is a certainty rather than an estimate — a negative answer
            means at least one bit was newly set, which *proves* the URL had
            never been recorded. The filter has no false negatives.

            When ``already_seen`` is ``True`` it is the rate implied by the
            filter's most recently observed fill, or ``None`` if no fill has
            been observed yet. ``None`` says "unknown", which is the honest
            answer: reading the fill costs a scan of the whole bit array, so
            it is not done per URL, and reporting a stale-but-plausible
            number would be worse than reporting none.
    """

    already_seen: bool
    fingerprint: URLFingerprint
    decision_timestamp: datetime
    estimated_false_positive_rate: float | None = None

    @property
    def is_new(self) -> bool:
        """Whether this call is what recorded the URL.

        The positive reading of :attr:`already_seen`, for call sites where
        the double negative would obscure the intent.
        """
        return not self.already_seen

    @property
    def is_certain(self) -> bool:
        """Whether the verdict carries no possibility of error.

        True exactly when the URL was new: bits are only ever set, never
        cleared, so a negative answer cannot be mistaken. A positive answer
        always could be.
        """
        return not self.already_seen
