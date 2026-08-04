"""Dispatch gating port.

The gate answers the second of the two scheduling questions: ordering picks
*which* URL deserves to go next, and the gate decides *whether it may go
now*. Keeping it behind a Protocol means the scheduler holds no opinion
about politeness policy — token buckets today, adaptive rates later.
"""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from crawler.core.models import DispatchCandidate, DispatchDecision


class DispatchGate(Protocol):
    """Decides whether a dispatch candidate may proceed."""

    def evaluate(self, candidate: DispatchCandidate) -> DispatchDecision:
        """Return whether ``candidate`` may be dispatched now.

        Pure inspection: no tokens are spent and no state advances, so a
        denied candidate can simply stay queued.
        """
        ...

    def select(self, candidates: Sequence[DispatchCandidate]) -> DispatchDecision:
        """Choose which of ``candidates`` to dispatch.

        ``candidates`` arrives in the frontier's dispatch order — priority,
        then ageing, then arrival. Implementations may reorder within that
        window to keep one domain from monopolising dispatch, but must do so
        deterministically.

        Returns an allowing decision naming the chosen candidate, or a
        denying decision when none may proceed. A denying decision names the
        first candidate, since that is the one whose blockage explains why
        nothing was dispatched.
        """
        ...

    def reserve(self, candidate: DispatchCandidate) -> None:
        """Charge ``candidate`` against its domain's allowance.

        Called only after an allowed candidate has actually been removed
        from the frontier, so budget is spent on work that really went out.
        """
        ...

    def next_wakeup(self) -> datetime | None:
        """Return the earliest instant some blocked domain becomes eligible.

        ``None`` when nothing is blocked. This only *computes* a deadline —
        it never sleeps, and the gate owns no timer. Waiting is the caller's
        business.
        """
        ...
