"""Bounded exponential backoff for transient Redis failures.

Deliberately hand-rolled rather than pulled from a retry library: the policy
is a dozen lines, and keeping it first-party means the sleep function and
jitter source can be injected, so tests assert exact delay sequences instead
of waiting real seconds.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from redis.exceptions import RedisError

from crawler.core.config import RedisConfig
from crawler.core.exceptions import ConfigurationError, PersistenceError
from crawler.core.logging import get_logger
from crawler.infrastructure.persistence.errors import is_transient, translate

_logger = get_logger(__name__)

type SleepFunction = Callable[[float], Awaitable[None]]


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryPolicy:
    """How often, and how patiently, a transient failure is retried.

    Attributes:
        max_attempts: Total attempts including the first. ``1`` disables
            retrying entirely.
        base_delay_seconds: Delay before the first retry.
        max_delay_seconds: Ceiling on any single delay, so a long attempt
            budget cannot produce an unbounded wait.
        jitter: When set, each delay is drawn uniformly from ``[0, delay]``
            ("full jitter"). This stops a cluster that lost Redis together
            from retrying in lockstep and re-creating the same spike on
            recovery. Disabled in tests for determinism.

    Raises:
        ConfigurationError: If the attempt or delay bounds are incoherent.
    """

    max_attempts: int
    base_delay_seconds: float
    max_delay_seconds: float
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ConfigurationError(f"max_attempts must be >= 1, got {self.max_attempts}")
        if self.base_delay_seconds <= 0:
            raise ConfigurationError(
                f"base_delay_seconds must be > 0, got {self.base_delay_seconds}"
            )
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ConfigurationError(
                "max_delay_seconds must be >= base_delay_seconds "
                f"({self.max_delay_seconds} < {self.base_delay_seconds})"
            )

    @classmethod
    def from_config(cls, config: RedisConfig) -> "RetryPolicy":
        """Return the policy described by ``config``."""
        return cls(
            max_attempts=config.max_retry_attempts,
            base_delay_seconds=config.retry_base_delay_seconds,
            max_delay_seconds=config.retry_max_delay_seconds,
        )

    def delay_for(self, attempt: int) -> float:
        """Return the un-jittered delay before ``attempt``, 1-based.

        ``attempt`` is the number of the retry about to be made: the delay
        before the first retry is ``base_delay_seconds``, doubling from
        there and capped at ``max_delay_seconds``.
        """
        if attempt < 1:
            raise ValueError(f"attempt must be >= 1, got {attempt}")
        # 2.0 ** rather than 2 **: mypy widens int ** int to Any, since a
        # negative exponent would yield a float.
        return min(self.base_delay_seconds * 2.0 ** (attempt - 1), self.max_delay_seconds)


async def run_with_retry[T](
    operation: str,
    call: Callable[[], Awaitable[T]],
    policy: RetryPolicy,
    *,
    sleep: SleepFunction | None = None,
    rng: random.Random | None = None,
) -> T:
    """Run ``call``, retrying transient Redis failures per ``policy``.

    Args:
        operation: Name used in log lines and error messages.
        call: Zero-argument coroutine factory. It is re-invoked per attempt,
            so it must be a factory rather than an already-created coroutine.
        policy: Attempt and delay bounds.
        sleep: Await-able delay, defaulting to :func:`asyncio.sleep`.
            Injectable so tests neither wait nor sleep in real time.
        rng: Jitter source, defaulting to a fresh :class:`random.Random`.

    Returns:
        Whatever ``call`` returns on its first successful attempt.

    Raises:
        PersistenceError: If the operation fails permanently, or if every
            attempt in the budget failed transiently. The final client
            exception is chained as ``__cause__``.
    """
    sleeper = sleep if sleep is not None else asyncio.sleep
    jitter_source = rng if rng is not None else random.Random()

    last_error: RedisError | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return await call()
        except RedisError as error:
            if not is_transient(error):
                # Permanent: surface immediately rather than burning the budget.
                raise translate(error, operation) from error
            last_error = error
            if attempt == policy.max_attempts:
                break
            delay = policy.delay_for(attempt)
            if policy.jitter:
                delay = jitter_source.uniform(0.0, delay)
            _logger.warning(
                "transient redis failure; retrying",
                extra={
                    "operation": operation,
                    "attempt": attempt,
                    "max_attempts": policy.max_attempts,
                    "delay_seconds": round(delay, 4),
                    "error": type(error).__name__,
                },
            )
            await sleeper(delay)

    # Unreachable unless the loop broke on the final transient failure.
    if last_error is None:  # pragma: no cover - defensive
        raise PersistenceError(f"redis {operation} failed without an error")
    raise PersistenceError(
        f"redis {operation} failed after {policy.max_attempts} attempts: "
        f"{type(last_error).__name__}: {last_error}"
    ) from last_error
