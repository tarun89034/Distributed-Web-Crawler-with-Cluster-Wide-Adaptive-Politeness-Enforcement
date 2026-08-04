"""Token bucket rate limiter.

The algorithm a crawler wants for politeness: it enforces a long-run average
rate while still permitting a short burst, which matches how a well-behaved
client actually behaves — a few quick requests when it arrives at a site,
then a steady trickle. A fixed delay between requests would forbid the burst;
a fixed window would allow twice the rate across a window boundary.
"""

import math
from typing import Final, final

from crawler.core.clock import Clock
from crawler.core.exceptions import RateLimiterError

#: Resolution of :class:`~datetime.datetime`, and therefore the granularity
#: any computed wait must be rounded to.
_MICROSECONDS_PER_SECOND: Final = 1_000_000


@final
class TokenBucket:
    """Tokens accrue continuously up to a cap and are spent per request.

    Refill is computed lazily from elapsed time rather than by a background
    task: there is no timer, no polling, and no busy waiting. A bucket that
    is never read costs nothing, and 10,000 idle domains cost 10,000 floats.

    Time is injected. Nothing here calls :func:`datetime.now`, so a test can
    advance the clock by an exact amount and assert an exact token count
    instead of sleeping and hoping.
    """

    __slots__ = ("_capacity", "_clock", "_last_refill_at", "_refill_rate", "_tokens")

    def __init__(
        self,
        *,
        capacity: float,
        refill_rate: float,
        clock: Clock,
        initial_tokens: float | None = None,
    ) -> None:
        """Initialise a bucket.

        Args:
            capacity: Maximum tokens held — the burst allowance.
            refill_rate: Tokens accrued per second — the steady-state rate.
            clock: Source of the current time.
            initial_tokens: Starting balance; defaults to full, so a domain
                seen for the first time may be contacted immediately.

        Raises:
            RateLimiterError: If capacity or refill rate is not positive, or
                the initial balance is out of range.
        """
        if capacity <= 0:
            raise RateLimiterError(f"capacity must be > 0, got {capacity}")
        if refill_rate <= 0:
            raise RateLimiterError(f"refill_rate must be > 0, got {refill_rate}")
        starting = capacity if initial_tokens is None else initial_tokens
        if not 0 <= starting <= capacity:
            raise RateLimiterError(f"initial_tokens must be in [0, {capacity}], got {starting}")
        self._capacity = capacity
        self._refill_rate = refill_rate
        self._clock = clock
        self._tokens = starting
        self._last_refill_at = clock()

    @property
    def capacity(self) -> float:
        """Maximum tokens the bucket holds."""
        return self._capacity

    @property
    def refill_rate(self) -> float:
        """Tokens accrued per second."""
        return self._refill_rate

    @property
    def available_tokens(self) -> float:
        """Tokens available now, refilling to the current instant first."""
        self.refill()
        return self._tokens

    def refill(self) -> None:
        """Credit tokens for time elapsed since the last refill.

        Idempotent within an instant: calling it repeatedly without the
        clock advancing changes nothing. A clock that moves backwards (an
        NTP correction) is treated as no elapsed time rather than debited,
        so tokens can never be destroyed by a time adjustment.
        """
        now = self._clock()
        elapsed = (now - self._last_refill_at).total_seconds()
        self._last_refill_at = now
        if elapsed <= 0:
            return
        self._tokens = min(self._capacity, self._tokens + elapsed * self._refill_rate)

    def peek(self) -> float:
        """Return available tokens without spending any.

        Refills first, so the answer reflects the present moment.
        """
        return self.available_tokens

    def consume(self, tokens: float = 1.0) -> bool:
        """Spend ``tokens`` if the balance allows, and report whether it did.

        Returns ``False`` and leaves the balance untouched when short, so a
        caller that is refused has spent nothing.

        Raises:
            RateLimiterError: If ``tokens`` is not positive.
        """
        if tokens <= 0:
            raise RateLimiterError(f"tokens to consume must be > 0, got {tokens}")
        self.refill()
        if self._tokens < tokens:
            return False
        self._tokens -= tokens
        return True

    def time_until_next_token(self, tokens: float = 1.0) -> float:
        """Return seconds until ``tokens`` are available, ``0.0`` if already.

        This is what lets the caller wait exactly long enough instead of
        polling — the reason nothing here needs a busy loop.

        The result is rounded **up** to whole microseconds, because that is
        the finest resolution a :class:`~datetime.datetime` can represent.
        Returning the exact quotient would let a caller wait the stated time,
        find itself a fraction of a token short, and spin — reintroducing the
        busy-wait this method exists to avoid. Waiting the returned duration
        is always sufficient.

        Raises:
            RateLimiterError: If ``tokens`` exceeds capacity, which no amount
                of waiting would satisfy.
        """
        if tokens <= 0:
            raise RateLimiterError(f"tokens must be > 0, got {tokens}")
        if tokens > self._capacity:
            raise RateLimiterError(f"cannot wait for {tokens} tokens; capacity is {self._capacity}")
        self.refill()
        if self._tokens >= tokens:
            return 0.0
        exact = (tokens - self._tokens) / self._refill_rate
        return math.ceil(exact * _MICROSECONDS_PER_SECOND) / _MICROSECONDS_PER_SECOND

    def set_refill_rate(self, refill_rate: float) -> None:
        """Change the steady-state rate, crediting elapsed time at the old one.

        Present so the adaptive controller can retune a live bucket without
        discarding its balance. Nothing in this milestone calls it with a
        changed value.

        Raises:
            RateLimiterError: If ``refill_rate`` is not positive.
        """
        if refill_rate <= 0:
            raise RateLimiterError(f"refill_rate must be > 0, got {refill_rate}")
        self.refill()
        self._refill_rate = refill_rate

    def __repr__(self) -> str:
        return (
            f"TokenBucket(tokens={self._tokens:.3f}, capacity={self._capacity}, "
            f"refill_rate={self._refill_rate})"
        )
