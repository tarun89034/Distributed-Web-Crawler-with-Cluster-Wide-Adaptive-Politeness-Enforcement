"""Bounded exponential backoff for transient forwarding failures.

The *policy* is the existing one:
:class:`~crawler.infrastructure.persistence.retry.RetryPolicy` already
expresses "how many attempts, how long between them, capped where, jittered
how", validates its own bounds, and is covered by its own tests. Restating
that arithmetic here would mean two backoff schedules that could drift apart,
so this module imports it rather than inventing a second one.

What could not be reused is the loop around it, because a retry loop is
defined by the exceptions it catches and the error it finally raises. The
Redis loop catches ``RedisError`` and raises ``PersistenceError``; letting a
persistence exception escape the forwarding path would defeat the point of
translating transport errors at all.

The delay is announced through ``on_retry`` before it is taken, so a caller
can emit an event while the wait is happening rather than after.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable

from crawler.core.exceptions import ForwardingError, ForwardingUnavailableError
from crawler.infrastructure.network.errors import is_transient
from crawler.infrastructure.persistence.retry import RetryPolicy, SleepFunction

#: Called with the 1-based attempt just failed, the delay about to be taken,
#: and the failure that caused it.
type RetryObserver = Callable[[int, float, ForwardingError], None]


async def run_with_transport_retry[T](
    operation: str,
    call: Callable[[], Awaitable[T]],
    policy: RetryPolicy,
    *,
    sleep: SleepFunction | None = None,
    rng: random.Random | None = None,
    on_retry: RetryObserver | None = None,
) -> T:
    """Run ``call``, retrying transient forwarding failures per ``policy``.

    Args:
        operation: Name used in the final error message.
        call: Zero-argument coroutine factory, re-invoked per attempt. It
            must be a factory rather than an already-created coroutine, since
            a coroutine cannot be awaited twice.
        policy: Attempt and delay bounds.
        sleep: Await-able delay, defaulting to :func:`asyncio.sleep`.
            Injectable so tests assert the attempt sequence without waiting.
        rng: Jitter source, defaulting to a fresh :class:`random.Random`.
        on_retry: Notified before each wait.

    Returns:
        Whatever ``call`` returns on its first successful attempt.

    Raises:
        EnvelopeRejectedError: Immediately, without consuming the attempt
            budget, if the destination refused the envelope permanently.
        ForwardingUnavailableError: If every attempt in the budget failed
            transiently. The final failure is chained as ``__cause__``.
    """
    sleeper = sleep if sleep is not None else asyncio.sleep
    jitter_source = rng if rng is not None else random.Random()

    last_error: ForwardingError | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return await call()
        except ForwardingError as error:
            if not is_transient(error):
                # Permanent: surface immediately rather than burning the
                # budget on an answer that cannot change.
                raise
            last_error = error
            if attempt == policy.max_attempts:
                break
            delay = policy.delay_for(attempt)
            if policy.jitter:
                # Full jitter: a cluster that lost a peer together must not
                # retry in lockstep and re-create the same spike on recovery.
                delay = jitter_source.uniform(0.0, delay)
            if on_retry is not None:
                on_retry(attempt, delay, error)
            await sleeper(delay)

    # Unreachable unless the loop broke on the final transient failure.
    if last_error is None:  # pragma: no cover - defensive
        raise ForwardingUnavailableError(f"{operation} failed without an error")
    raise ForwardingUnavailableError(
        f"{operation} failed after {policy.max_attempts} attempts: {last_error.message}"
    ) from last_error
