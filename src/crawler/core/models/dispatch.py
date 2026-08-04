"""Models describing a dispatch decision.

These exist to give the scheduling path an explicit vocabulary *before* the
politeness controller needs one. Today every candidate is allowed; when
per-domain rate limiting arrives it will answer with the same
:class:`DispatchDecision` type, denying rather than allowing, and no caller
signature has to change.
"""

from dataclasses import dataclass
from typing import Self

from crawler.core.models.frontier import QueueEntry
from crawler.core.value_objects import DomainName

#: Reason recorded when a candidate is cleared for dispatch.
READY = "ready"


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchCandidate:
    """A queued entry being considered for dispatch, with scheduling context.

    A candidate is what the scheduler *inspects*; a :class:`QueueEntry` is
    what it eventually hands out. Separating the two lets work be examined
    without being consumed — the thing a politeness check needs, since a
    domain that is rate-limited must leave its URL in the queue.

    ``domain`` is carried alongside the entry rather than read from
    ``entry.domain`` on demand. Deriving it means re-parsing and re-
    validating the URL, and per-domain politeness will consult it on every
    scheduling decision; the frontier computes it once at inspection time
    instead. :meth:`from_entry` is the sanctioned constructor and keeps the
    two consistent.

    Attributes:
        entry: The queued work item.
        domain: The entry's domain — the unit of ownership and rate limiting.
        enqueue_sequence: The frontier's monotonic arrival number for this
            entry. Stable across inspections, so a caller can tell whether it
            is looking at the same head of queue as a moment ago.
    """

    entry: QueueEntry
    domain: DomainName
    enqueue_sequence: int

    @classmethod
    def from_entry(cls, entry: QueueEntry, enqueue_sequence: int) -> Self:
        """Build a candidate for ``entry``, deriving its domain."""
        return cls(entry=entry, domain=entry.domain, enqueue_sequence=enqueue_sequence)


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchDecision:
    """The outcome of asking whether a candidate may be dispatched now.

    Every decision carries a ``reason``, including the allowing ones, so a
    log line explains *why* a URL went out as readily as why it was held
    back.

    Attributes:
        candidate: The entry the decision concerns.
        allowed: Whether the candidate may be dispatched.
        reason: Short machine-comparable descriptor of the outcome.
    """

    candidate: DispatchCandidate
    allowed: bool
    reason: str

    @classmethod
    def allow(cls, candidate: DispatchCandidate, reason: str = READY) -> Self:
        """Return a decision clearing ``candidate`` for dispatch."""
        return cls(candidate=candidate, allowed=True, reason=reason)

    @classmethod
    def deny(cls, candidate: DispatchCandidate, reason: str) -> Self:
        """Return a decision holding ``candidate`` back.

        Unused until the politeness milestone: a denied candidate stays
        queued, so the caller must not treat this as a discard.
        """
        return cls(candidate=candidate, allowed=False, reason=reason)

    @property
    def entry(self) -> QueueEntry:
        """The work item this decision concerns."""
        return self.candidate.entry

    @property
    def domain(self) -> DomainName:
        """The domain this decision concerns."""
        return self.candidate.domain
