"""The runtime loop that turns one crawl iteration into a running crawler.

Everything here is the part of "keep crawling" that is *not* a crawl
decision: how many iterations run at once, what to do when there is nothing
to do, how a stop unwinds, and how many iterations are still in flight when
one arrives. None of that is business logic, and none of it belongs in an
application service — which is why this sits beside ``HeartbeatScheduler``
rather than beside ``CrawlerService``.

The split is the same one the politeness engine makes. ``next_wakeup()``
computes an instant and forms no opinion about sleeping; this waits. The
crawl service runs one iteration and forms no opinion about the next one;
this repeats it. Business logic that sleeps can only be tested by waiting,
and the milestone-10 suite is proof of what avoiding that buys: every test
below runs on a synthetic timeline with no real second passing.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import CanonicalOutcome, CrawlStatus
from crawler.core.exceptions import ConfigurationError, CrawlerError
from crawler.core.logging import get_logger
from crawler.core.models import CrawlOutcome, CrawlProgress

_logger = get_logger(__name__)

#: One turn of the crawl. Re-invoked per iteration, so it is a factory of
#: coroutines rather than one coroutine.
type CrawlIteration = Callable[[], Awaitable[CrawlOutcome]]

#: When the next politeness-blocked domain becomes dispatchable, or ``None``
#: when nothing is waiting on a deadline. Supplied rather than computed: the
#: scheduler owns that calculation and this loop only acts on it.
type WakeupSource = Callable[[], Awaitable[datetime | None]]

#: Await-able delay in seconds, defaulting to :func:`asyncio.sleep`.
type SleepFunction = Callable[[float], Awaitable[None]]

#: How long an idle worker waits when nothing is waiting on politeness — an
#: empty frontier, or one holding only work this node does not own. Short
#: enough that a forwarded envelope is picked up promptly, long enough that an
#: idle node is not spinning: at 250 ms a node with nothing to do wakes four
#: times a second and does nothing measurable in between.
DEFAULT_IDLE_POLL_SECONDS: Final = 0.25

#: Ceiling on any single idle wait, however distant the computed wakeup. A
#: politeness deadline an hour out must not make a worker unresponsive for an
#: hour: work can arrive from a peer at any moment, and a bounded wait is what
#: lets the loop notice it without the frontier having to signal.
MAX_IDLE_WAIT_SECONDS: Final = 5.0


@final
class CrawlLoop:
    """Runs crawl iterations continuously, in a bounded pool of workers.

    Concurrency is expressed **structurally**: the pool holds
    ``concurrency`` workers, each running one iteration at a time, so at most
    that many iterations are ever in flight. There is deliberately no separate
    semaphore. It would guard exactly the invariant the pool size already
    guarantees, and two mechanisms enforcing one limit is how they come to
    disagree — the same reason ownership is derived from the ring rather than
    also being stored.

    **A failed iteration never stops a worker.** ``CrawlerService`` already
    contains ordinary crawl failures and reports them as outcomes, so anything
    reaching this layer is unexpected by definition. It is logged with a
    traceback and the worker continues, because a loop that died quietly would
    leave a node that answers every probe, holds a frontier, publishes
    heartbeats, and crawls nothing.

    :class:`asyncio.CancelledError` is deliberately not caught. It inherits
    from ``BaseException``, so a cancelled worker unwinds and stops, which is
    what shutdown needs.
    """

    __slots__ = (
        "_clock",
        "_concurrency",
        "_idle_poll_seconds",
        "_in_flight",
        "_iteration",
        "_next_wakeup",
        "_progress",
        "_sleep",
        "_stopping",
        "_workers",
    )

    def __init__(
        self,
        iteration: CrawlIteration,
        *,
        concurrency: int,
        next_wakeup: WakeupSource | None = None,
        clock: Clock | None = None,
        sleep: SleepFunction | None = None,
        idle_poll_seconds: float = DEFAULT_IDLE_POLL_SECONDS,
    ) -> None:
        """Initialise the loop.

        Args:
            iteration: Runs one crawl iteration. Typed as a callable rather
                than as ``CrawlerService`` so infrastructure does not name an
                application class — the dependency points the other way.
            concurrency: How many iterations may run at once. Comes from
                ``CRAWLER_MAX_CONCURRENT_FETCHES``, since an iteration is
                one fetch plus the work around it.
            next_wakeup: When politeness next releases a domain. Optional; an
                ungated scheduler has no deadline to offer, and the loop then
                falls back to polling.
            clock: Source of the current time, used to turn a wakeup instant
                into a delay.
            sleep: Await-able delay. Injectable so tests neither wait nor
                sleep in real time.
            idle_poll_seconds: How long to wait when there is no deadline.

        Raises:
            ConfigurationError: If ``concurrency`` is below 1 or
                ``idle_poll_seconds`` is not positive. A pool of zero workers
                is a crawler that cannot crawl, and a zero poll is a busy
                loop; both are wiring mistakes worth failing at startup for.
        """
        if concurrency < 1:
            raise ConfigurationError(f"crawl loop concurrency must be >= 1, got {concurrency}")
        if idle_poll_seconds <= 0:
            raise ConfigurationError(
                f"crawl loop idle_poll_seconds must be > 0, got {idle_poll_seconds}"
            )
        self._iteration = iteration
        self._concurrency = concurrency
        self._next_wakeup = next_wakeup
        self._clock = clock if clock is not None else system_clock
        self._sleep = sleep if sleep is not None else asyncio.sleep
        self._idle_poll_seconds = idle_poll_seconds
        self._workers: list[asyncio.Task[None]] = []
        self._in_flight = 0
        # An Event rather than a flag: it is set from outside the workers —
        # a signal handler, a shutdown phase — while they are suspended, and
        # an Event is the primitive that says so at the type level as well as
        # in the code. Constructed here safely, since Python 3.10 removed the
        # loop binding that once made that a hazard.
        self._stopping = asyncio.Event()
        self._progress = CrawlProgress()

    @property
    def concurrency(self) -> int:
        """How many iterations may run at once."""
        return self._concurrency

    @property
    def running(self) -> bool:
        """Whether the worker pool is active."""
        return bool(self._workers)

    @property
    def stopping(self) -> bool:
        """Whether workers have been asked to finish and stop."""
        return self._stopping.is_set()

    def request_stop(self) -> None:
        """Ask the workers to stop after the iterations they are running.

        The gentle half of stopping, and the reason it is separate from
        :meth:`aclose`. An orderly shutdown wants *no new work started* well
        before it wants *work abandoned*: the phases in between close the
        inbound endpoint and wait, and a page already being fetched should
        finish in that window rather than being cancelled at the start of it.

        Synchronous and idempotent, so a signal handler may call it.
        """
        self._stopping.set()

    def in_flight(self) -> int:
        """Return how many iterations are executing right now.

        A method rather than a property because this is what an orderly stop
        polls while draining, and
        :class:`~crawler.bootstrap.lifecycle.GracefulShutdown` takes it as a
        callable — the drain phase asks *something* how much work is
        outstanding without knowing that a crawl loop is what answers.
        """
        return self._in_flight

    def progress(self) -> CrawlProgress:
        """Return what this loop has done so far.

        A fresh immutable snapshot per call, carrying the live in-flight count
        alongside the cumulative totals.
        """
        return CrawlProgress(
            iterations=self._progress.iterations,
            idle_iterations=self._progress.idle_iterations,
            pages_fetched=self._progress.pages_fetched,
            pages_failed=self._progress.pages_failed,
            links_discovered=self._progress.links_discovered,
            links_accepted=self._progress.links_accepted,
            links_routed=self._progress.links_routed,
            links_forwarded=self._progress.links_forwarded,
            links_dropped=self._progress.links_dropped,
            pages_robots_denied=self._progress.pages_robots_denied,
            pages_nofollow=self._progress.pages_nofollow,
            pages_noindex=self._progress.pages_noindex,
            canonical_honoured=self._progress.canonical_honoured,
            canonical_placed=self._progress.canonical_placed,
            canonical_rejected=self._progress.canonical_rejected,
            canonical_self=self._progress.canonical_self,
            fetch_seconds=self._progress.fetch_seconds,
            retries_scheduled=self._progress.retries_scheduled,
            retries_exhausted=self._progress.retries_exhausted,
            retry_attempts=self._progress.retry_attempts,
            retry_successes=self._progress.retry_successes,
            retry_failures=self._progress.retry_failures,
            retry_delay_seconds=self._progress.retry_delay_seconds,
            in_flight=self._in_flight,
        )

    async def run_once(self) -> CrawlOutcome:
        """Run one iteration, record it, and return the outcome.

        The unit the pool repeats, exposed so a test — or a one-shot tool —
        can drive the crawl a single step at a time with no loop, no pool, and
        no clock involved.
        """
        self._in_flight += 1
        try:
            outcome = await self._iteration()
        finally:
            # Decremented in `finally` so a cancelled or failed iteration does
            # not leak a permanently in-flight unit. A drain phase waiting on
            # a count that can only rise would wait out its whole timeout on
            # every stop.
            self._in_flight -= 1
        self._record(outcome)
        return outcome

    async def run(self) -> None:
        """Run iterations until stopped, waiting when there is nothing to do.

        The body of one worker. Public so a caller that wants a single-worker
        crawl on its own task can have one without the pool.

        Ends when :meth:`request_stop` has been called, or when the task is
        cancelled. The check sits at the top rather than the bottom so a
        worker that is asleep and then asked to stop does not fetch one more
        page on its way out.
        """
        while not self._stopping.is_set():
            outcome = await self._guarded_iteration()
            if outcome is not None and not outcome.is_idle:
                continue
            if self._stopping.is_set():
                return
            await self._wait_for_work()

    async def start(self) -> None:
        """Start the worker pool.

        Raises:
            RuntimeError: If already running. Starting twice would double the
                configured concurrency, which is a wiring bug rather than a
                condition to recover from.
        """
        if self._workers:
            raise RuntimeError("crawl loop is already running")
        self._stopping.clear()
        self._workers = [
            asyncio.create_task(self.run(), name=f"crawl-worker-{index}")
            for index in range(self._concurrency)
        ]
        _logger.info(
            "crawl loop started",
            extra={"workers": self._concurrency, "idle_poll_seconds": self._idle_poll_seconds},
        )

    async def aclose(self) -> None:
        """Stop every worker and wait for them to unwind.

        Idempotent, so shutdown paths may call it unconditionally.

        Cancellation is what stops an iteration mid-fetch, and that is
        deliberate: the alternative is waiting for every in-flight request to
        finish on its own timeout budget, which can be a minute per worker. An
        orderly stop drains *first*, with its own bounded wait, and reaches
        here only for whatever is left.
        """
        if not self._workers:
            return
        self._stopping.set()
        workers, self._workers = self._workers, []
        for worker in workers:
            worker.cancel()
        # The workers are cancelled deliberately, so their CancelledError is
        # the expected outcome rather than a failure to report.
        for worker in workers:
            with suppress(asyncio.CancelledError):
                await worker
        progress = self.progress()
        _logger.info(
            "crawl loop stopped",
            extra={
                "iterations": progress.iterations,
                "pages_fetched": progress.pages_fetched,
                "pages_failed": progress.pages_failed,
                "links_accepted": progress.links_accepted,
            },
        )

    async def _guarded_iteration(self) -> CrawlOutcome | None:
        """Run one iteration, absorbing anything it raises.

        Returns ``None`` when the iteration failed, which the caller treats
        exactly as it treats an idle turn: wait before trying again. Retrying
        a broken component as fast as the event loop allows would turn one
        fault into a log flood and a busy core.
        """
        try:
            return await self.run_once()
        except CrawlerError as error:
            _logger.warning(
                "crawl iteration failed; continuing",
                extra={"error": type(error).__name__, "detail": error.message},
            )
        except Exception as error:
            # Not a failure this code anticipated, which makes it a bug. It is
            # still not a reason to stop crawling, so it is reported as loudly
            # as a log allows and the worker continues.
            _logger.error(
                "crawl iteration raised an unexpected error; continuing",
                exc_info=error,
                extra={"error": type(error).__name__},
            )
        return None

    async def _wait_for_work(self) -> None:
        """Wait before asking for work again.

        Waits until the next politeness deadline when there is one, and for
        the poll interval when there is not. Either way the wait is capped by
        :data:`MAX_IDLE_WAIT_SECONDS`, because work can arrive from a peer at
        any moment and a worker asleep until a distant deadline would not
        notice it.
        """
        await self._sleep(await self._idle_delay())

    async def _idle_delay(self) -> float:
        """Return how long to wait before the next attempt, in seconds."""
        if self._next_wakeup is None:
            return self._idle_poll_seconds
        try:
            wakeup = await self._next_wakeup()
        except CrawlerError as error:
            # A scheduler that cannot say when to wake is not a reason to stop
            # crawling; it is a reason to poll.
            _logger.warning(
                "could not compute the next wakeup; polling instead",
                extra={"error": type(error).__name__, "detail": error.message},
            )
            return self._idle_poll_seconds
        if wakeup is None:
            return self._idle_poll_seconds
        delay = (wakeup - self._clock()).total_seconds()
        # A deadline already past means a domain is due now, so the shortest
        # useful wait is one event-loop turn rather than none: returning zero
        # from every worker at once would spin the pool against a frontier
        # that is empty for some other reason.
        return min(max(delay, 0.0), MAX_IDLE_WAIT_SECONDS)

    def _record(self, outcome: CrawlOutcome) -> None:
        """Fold one outcome into the cumulative totals.

        The retry figures are counted here rather than by the retry policy,
        because this is the only place that sees *both* ends of a retry: an
        outcome says a retry was scheduled, and a later outcome says an
        attempt above the first was made and how it went. A policy counting
        its own decisions could report how many retries it ordered and never
        whether any of them worked.
        """
        current = self._progress
        retried = outcome.is_retry and not outcome.is_idle
        canonical = outcome.canonical_outcome
        honoured = canonical is CanonicalOutcome.HONOURED
        rejected = canonical is CanonicalOutcome.REJECTED
        self_referential = canonical is CanonicalOutcome.SELF_REFERENTIAL
        self._progress = CrawlProgress(
            iterations=current.iterations + 1,
            idle_iterations=current.idle_iterations + (1 if outcome.is_idle else 0),
            pages_fetched=current.pages_fetched + (1 if outcome.fetched else 0),
            pages_failed=current.pages_failed + (1 if outcome.failed else 0),
            links_discovered=current.links_discovered + outcome.discovered_links,
            links_accepted=current.links_accepted + outcome.accepted_links,
            links_routed=current.links_routed + outcome.routed_links,
            links_forwarded=current.links_forwarded + outcome.forwarded_links,
            links_dropped=current.links_dropped + outcome.dropped_links,
            pages_robots_denied=current.pages_robots_denied + (1 if outcome.robots_denied else 0),
            pages_nofollow=current.pages_nofollow + (1 if outcome.nofollow else 0),
            pages_noindex=current.pages_noindex + (1 if outcome.noindex else 0),
            canonical_honoured=current.canonical_honoured + (1 if honoured else 0),
            canonical_placed=current.canonical_placed + (1 if outcome.canonical_placed else 0),
            canonical_rejected=current.canonical_rejected + (1 if rejected else 0),
            canonical_self=current.canonical_self + (1 if self_referential else 0),
            fetch_seconds=current.fetch_seconds + outcome.fetch_duration_seconds,
            retries_scheduled=current.retries_scheduled + (1 if outcome.retry_scheduled else 0),
            retries_exhausted=current.retries_exhausted + (1 if outcome.retry_exhausted else 0),
            retry_attempts=current.retry_attempts + (1 if retried else 0),
            # A retry that ends in a robots denial counts as neither: nothing
            # failed and no page was produced, which is the same reason
            # `pages_robots_denied` is kept apart from `pages_failed`.
            retry_successes=(
                current.retry_successes
                + (1 if retried and outcome.status is CrawlStatus.COMPLETED else 0)
            ),
            retry_failures=current.retry_failures + (1 if retried and outcome.failed else 0),
            retry_delay_seconds=current.retry_delay_seconds + outcome.retry_delay_seconds,
        )

    async def __aenter__(self) -> "CrawlLoop":
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return (
            f"CrawlLoop(concurrency={self._concurrency}, running={self.running}, "
            f"iterations={self._progress.iterations}, in_flight={self._in_flight})"
        )
