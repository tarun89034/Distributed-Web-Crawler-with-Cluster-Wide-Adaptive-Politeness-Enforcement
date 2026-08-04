"""Dispatch gates other than the politeness controller."""

from collections.abc import Sequence
from datetime import datetime
from typing import final

from crawler.core.models import DispatchCandidate, DispatchDecision


@final
class AllowAllDispatchGate:
    """A gate that never holds anything back.

    Implements the :class:`~crawler.core.interfaces.DispatchGate` port as a
    null object, so a scheduler wired without politeness behaves exactly as
    it did before gating existed: the first candidate in frontier order is
    always chosen, and no state is kept.

    Useful for tests that isolate ordering from rate limiting, and for
    running a node with politeness deliberately switched off.
    """

    __slots__ = ()

    def evaluate(self, candidate: DispatchCandidate) -> DispatchDecision:
        """Allow ``candidate``."""
        return DispatchDecision.allow(candidate)

    def select(self, candidates: Sequence[DispatchCandidate]) -> DispatchDecision:
        """Allow the first candidate, preserving frontier order exactly.

        Raises:
            ValueError: If ``candidates`` is empty.
        """
        if not candidates:
            raise ValueError("select requires at least one candidate")
        return DispatchDecision.allow(candidates[0])

    def reserve(self, candidate: DispatchCandidate) -> None:
        """Record nothing; this gate keeps no allowance."""

    def next_wakeup(self) -> datetime | None:
        """Return ``None``: nothing is ever waiting on this gate."""
        return None
