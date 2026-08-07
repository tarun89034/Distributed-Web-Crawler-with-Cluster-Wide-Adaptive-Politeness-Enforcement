"""The :class:`CanonicalVerdict` model.

What a page's ``<link rel="canonical">`` claim was allowed to mean. In
chapter 6's vocabulary this is a **Report**: generated output describing a
decision already taken, which nothing reads back to make another one.

The model records the decision. It does not make it — comparing two hosts is
:class:`~crawler.core.interfaces.CanonicalPolicy`'s job, and a verdict that
could construct itself from two URLs would be a second place the rule lives.
"""

from dataclasses import dataclass

from crawler.core.domain import CanonicalOutcome
from crawler.core.value_objects import URL

#: Reason on a verdict for a page that named itself.
REASON_SELF: str = "self-referential"

#: Reason on an honoured verdict: the claim named the host that made it.
REASON_SAME_HOST: str = "same-host"

#: Reason on a rejected verdict: the claim named a host it does not serve.
#: This is the security boundary, and it is the only reason a claim is
#: refused — see :class:`~crawler.core.interfaces.CanonicalPolicy`.
REASON_CROSS_HOST: str = "cross-host"


@dataclass(frozen=True, slots=True, kw_only=True)
class CanonicalVerdict:
    """What one page's canonical claim was permitted to do.

    Attributes:
        source_url: The page that made the claim — the URL it was served
            from, and the only authority behind the claim.
        declared_url: The URL the page named, normalised. Recorded whatever
            the outcome, because a rejected claim is exactly the thing an
            operator investigating a hostile page wants to read.
        outcome: Whether the claim was honoured, rejected, or was the page
            naming itself.
        reason: Why, in a token suitable for a metric label or a log field.

    ``declared_url`` is retained on a rejection deliberately. Dropping it
    would make the counter of rejections the only evidence that anything
    happened, and "something claimed something" is not enough to act on.
    """

    source_url: URL
    declared_url: URL
    outcome: CanonicalOutcome
    reason: str

    @property
    def honoured(self) -> bool:
        """Whether the claimed URL may enter the crawl.

        The single question the orchestrator asks. It is a property rather
        than a field so there is one definition of what "honoured" means, and
        no way to construct a verdict whose flag and outcome disagree.
        """
        return self.outcome is CanonicalOutcome.HONOURED

    @property
    def rejected(self) -> bool:
        """Whether the claim was refused, as opposed to merely self-referential.

        The distinction the caller needs in order to decide what is worth
        reporting: a refusal is an event, and a page naming itself is not.
        """
        return self.outcome is CanonicalOutcome.REJECTED

    @property
    def canonical_url(self) -> URL | None:
        """The URL to place, or ``None`` when there is nothing to place.

        ``None`` for both a rejection and a self-reference, which is correct
        for the caller even though the two are different facts: neither
        produces a URL the crawler did not already have.
        """
        return self.declared_url if self.honoured else None

    @classmethod
    def self_referential(cls, *, source_url: URL, declared_url: URL) -> "CanonicalVerdict":
        """Return the verdict for a page that named itself."""
        return cls(
            source_url=source_url,
            declared_url=declared_url,
            outcome=CanonicalOutcome.SELF_REFERENTIAL,
            reason=REASON_SELF,
        )

    @classmethod
    def honour(cls, *, source_url: URL, declared_url: URL) -> "CanonicalVerdict":
        """Return a verdict admitting ``declared_url`` to the crawl."""
        return cls(
            source_url=source_url,
            declared_url=declared_url,
            outcome=CanonicalOutcome.HONOURED,
            reason=REASON_SAME_HOST,
        )

    @classmethod
    def reject(
        cls, *, source_url: URL, declared_url: URL, reason: str = REASON_CROSS_HOST
    ) -> "CanonicalVerdict":
        """Return a verdict refusing ``declared_url``."""
        return cls(
            source_url=source_url,
            declared_url=declared_url,
            outcome=CanonicalOutcome.REJECTED,
            reason=reason,
        )
