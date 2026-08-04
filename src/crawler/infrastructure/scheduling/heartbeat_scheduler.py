"""Periodic execution for the cluster observation layer.

Scheduling is infrastructure, the same way sockets and Redis clients are.
The application services this drives — publishing a heartbeat, observing
membership — each perform exactly one operation and return; none of them
owns a timer, a loop, or a sleep. That is the same split the politeness
engine makes, where ``next_wakeup()`` computes an instant and the caller
decides what to do about it, and it exists for the same reason: business
logic that sleeps can only be tested by waiting.

Everything time-related here is injected. The :data:`Clock` decides when the
next run is due and the sleep function decides how waiting happens, so tests
assert an exact sequence of deadlines and delays without a single real
second passing.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.exceptions import ConfigurationError, CrawlerError
from crawler.core.logging import get_logger

_logger = get_logger(__name__)

#: The operation to run on each tick. A scheduler decides *when*, never
#: *what with*: it takes no arguments and discards whatever comes back, so a
#: publisher that returns the heartbeat it wrote and a monitor that returns a
#: snapshot can both be driven without either knowing it is on a loop.
type ScheduledTask = Callable[[], Awaitable[object]]

#: Await-able delay in seconds, defaulting to :func:`asyncio.sleep`.
type SleepFunction = Callable[[float], Awaitable[None]]

_MINIMUM_INTERVAL_SECONDS: Final = 0.001


@final
class HeartbeatScheduler:
    """Runs one asynchronous operation at a fixed interval.

    Owns a background task, so the crawler never waits on a heartbeat: the
    publication happens on its own task and the fetch loop is not aware of
    it. A publication that is slow delays the next heartbeat, and nothing
    else.

    **Failures never stop the loop.** A heartbeat that fails to publish is
    ordinary — the coordination store was briefly unreachable — and the right
    response is to try again at the next tick, not to stop announcing this
    node for the lifetime of the process. Expected failures are logged at
    WARNING and unexpected ones at ERROR with a traceback, but both continue.
    A background loop that dies quietly is worse than one that complains: the
    node would go silent and look, to every observer, exactly like a node
    that had failed.

    :class:`asyncio.CancelledError` is deliberately not caught. It inherits
    from ``BaseException``, so a cancelled scheduler unwinds and stops, which
    is what shutdown needs.
    """

    __slots__ = (
        "_clock",
        "_failures",
        "_handle",
        "_interval",
        "_name",
        "_sleep",
        "_task",
        "_ticks",
    )

    def __init__(
        self,
        interval_seconds: float,
        task: ScheduledTask,
        *,
        name: str,
        clock: Clock | None = None,
        sleep: SleepFunction | None = None,
    ) -> None:
        """Initialise the scheduler.

        Args:
            interval_seconds: Gap between the start of one run and the next.
            task: The operation to run. Re-invoked per tick, so it must be a
                factory of coroutines rather than one coroutine.
            name: Identifies the loop in logs and in the task name, so a
                stuck scheduler is attributable.
            clock: Source of the current time, used to compute deadlines.
            sleep: Await-able delay. Injectable so tests neither wait nor
                sleep in real time.

        Raises:
            ConfigurationError: If the interval is not positive.
        """
        if interval_seconds < _MINIMUM_INTERVAL_SECONDS:
            raise ConfigurationError(
                f"scheduler interval_seconds must be >= {_MINIMUM_INTERVAL_SECONDS}, "
                f"got {interval_seconds}"
            )
        self._interval = interval_seconds
        self._task = task
        self._name = name
        self._clock = clock if clock is not None else system_clock
        self._sleep = sleep if sleep is not None else asyncio.sleep
        self._handle: asyncio.Task[None] | None = None
        self._ticks = 0
        self._failures = 0

    @property
    def interval_seconds(self) -> float:
        """Gap between runs."""
        return self._interval

    @property
    def name(self) -> str:
        """Identifier used in logs."""
        return self._name

    @property
    def running(self) -> bool:
        """Whether the background loop is active."""
        return self._handle is not None

    @property
    def ticks(self) -> int:
        """How many runs have been attempted."""
        return self._ticks

    @property
    def failures(self) -> int:
        """How many runs raised."""
        return self._failures

    def next_deadline(self, previous: datetime) -> datetime:
        """Return when the run after ``previous`` is due.

        Deadlines advance from the *previous deadline*, not from the moment
        the last run finished, so a slow run does not push every later one
        back and the interval does not drift.

        The exception is a run that overshot its own deadline — a long stall,
        a suspended process. Then the schedule realigns to now instead of
        firing the whole backlog at once. Publishing five heartbeats
        back-to-back after a pause tells an observer nothing that the latest
        one does not, and the burst would arrive exactly when the store is
        least likely to want it.
        """
        now = self._clock()
        candidate = previous + timedelta(seconds=self._interval)
        if candidate <= now:
            return now + timedelta(seconds=self._interval)
        return candidate

    async def tick(self) -> bool:
        """Run the operation once, absorbing any failure.

        Returns:
            Whether the run completed without raising.
        """
        self._ticks += 1
        try:
            await self._task()
        except CrawlerError as error:
            self._failures += 1
            _logger.warning(
                "scheduled task failed; retrying at the next interval",
                extra={
                    "scheduler": self._name,
                    "tick": self._ticks,
                    "interval_seconds": self._interval,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return False
        except Exception as error:
            # Not a failure this code anticipated, which makes it a bug. It
            # is still not a reason to stop announcing the node, so it is
            # reported as loudly as a log allows and the loop continues.
            self._failures += 1
            _logger.error(
                "scheduled task raised an unexpected error; retrying at the next interval",
                exc_info=error,
                extra={
                    "scheduler": self._name,
                    "tick": self._ticks,
                    "interval_seconds": self._interval,
                    "error": type(error).__name__,
                },
            )
            return False
        return True

    async def run(self) -> None:
        """Run the operation immediately and then every interval, until cancelled.

        The first run is immediate rather than one interval away: a node that
        has just started should say so at once, not be invisible to the
        cluster for its first interval.
        """
        deadline = self._clock()
        while True:
            await self.tick()
            deadline = self.next_deadline(deadline)
            await self._sleep(max(0.0, (deadline - self._clock()).total_seconds()))

    async def start(self) -> None:
        """Begin running the operation on a background task.

        Raises:
            RuntimeError: If already running. Starting twice would leave two
                loops publishing at the same interval, which is a wiring bug
                rather than a condition to recover from.
        """
        if self._handle is not None:
            raise RuntimeError(f"scheduler {self._name!r} is already running")
        self._handle = asyncio.create_task(self.run(), name=f"scheduler:{self._name}")
        _logger.info(
            "scheduler started",
            extra={"scheduler": self._name, "interval_seconds": self._interval},
        )

    async def aclose(self) -> None:
        """Stop the background task and wait for it to unwind.

        Idempotent, so shutdown paths may call it unconditionally.
        """
        if self._handle is None:
            return
        handle, self._handle = self._handle, None
        handle.cancel()
        # The task is cancelled deliberately, so its CancelledError is the
        # expected outcome rather than a failure to report.
        with suppress(asyncio.CancelledError):
            await handle
        _logger.info(
            "scheduler stopped",
            extra={"scheduler": self._name, "ticks": self._ticks, "failures": self._failures},
        )

    async def __aenter__(self) -> "HeartbeatScheduler":
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return (
            f"HeartbeatScheduler(name={self._name!r}, interval={self._interval}, "
            f"ticks={self._ticks}, failures={self._failures})"
        )
