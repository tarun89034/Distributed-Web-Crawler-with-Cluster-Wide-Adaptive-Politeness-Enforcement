"""Orderly shutdown — stopping without losing more than necessary.

A crawler killed abruptly leaves three kinds of mess: peers that keep
forwarding to a node that is gone, in-flight requests abandoned mid-response,
and sockets and pools released only when the process table cleans up after
it. None of them is fatal and all of them cost somebody time, so stopping
properly is worth the hundred lines it takes.

The order is the whole design, and it runs outermost-inward: stop generating
work, stop accepting it, let what is already running finish, write out what
must survive, and only then release the things the earlier phases were using.
Reversing any pair of those breaks the one before it — closing the Redis pool
before withdrawing the heartbeat means the withdrawal cannot be written, and
closing the forwarding server before draining means the handlers that were
mid-flight cannot answer.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import ShutdownPhase
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger
from crawler.core.models import PhaseRecord, ShutdownReport

if TYPE_CHECKING:
    from crawler.bootstrap.composition import CompositionRoot

_logger = get_logger(__name__)

#: How long the drain phase waits for in-flight work before giving up on it.
#: Chosen to sit inside the ten-second grace period orchestrators commonly
#: allow before escalating to a kill: a shutdown that outlives its grace
#: period is not a graceful shutdown, it is a slower ungraceful one.
DEFAULT_DRAIN_TIMEOUT_SECONDS: Final = 5.0

#: How often the drain phase re-checks whether in-flight work has finished.
_DRAIN_POLL_SECONDS: Final = 0.05


@final
class GracefulShutdown:
    """Stops a node in phases, and reports what each phase did.

    Idempotent: calling it twice runs the phases once and returns the same
    report. That matters because shutdown is triggered from at least two
    places — a signal handler and a context manager exit — and both firing is
    the normal case rather than a bug to guard against.

    **Failures never abandon the remaining phases.** A phase that raises is
    recorded and the next one runs anyway, because the phases after any given
    failure are the ones that release resources. A shutdown that stopped at
    the first error would leak precisely when something had already gone
    wrong.
    """

    __slots__ = ("_clock", "_drain_timeout", "_in_flight", "_report", "_root", "_sleep")

    def __init__(
        self,
        root: "CompositionRoot",
        *,
        clock: Clock | None = None,
        drain_timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS,
        in_flight: Callable[[], int] | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        """Initialise the shutdown sequence.

        Args:
            root: The object graph to stop.
            clock: Source of the report timestamp.
            drain_timeout_seconds: How long to wait for in-flight work.
            in_flight: Returns how many units of work are still running.
                Injected because *what counts as in flight* belongs to
                whatever is running the work — a crawl loop knows, and this
                does not. Defaults to the node's own crawl loop, which
                reports zero when there is none: a node that only coordinates
                has nothing to drain once the first phase has stopped its
                observation loops.
            sleep: Await-able delay used while draining. Injectable so tests
                exercise the wait without one elapsing.
        """
        self._root = root
        self._clock = clock if clock is not None else system_clock
        self._drain_timeout = drain_timeout_seconds
        self._in_flight = in_flight if in_flight is not None else root.crawl_in_flight
        self._sleep = sleep if sleep is not None else _async_sleep
        self._report: ShutdownReport | None = None

    @property
    def report(self) -> ShutdownReport | None:
        """What the stop did, or ``None`` if it has not run."""
        return self._report

    @property
    def stopped(self) -> bool:
        """Whether the sequence has already run."""
        return self._report is not None

    async def shutdown(self) -> ShutdownReport:
        """Run every phase in order and return what they did."""
        if self._report is not None:
            return self._report

        started_at = self._clock()
        discarded = await self._queued_urls()
        phases = [
            await self._run(ShutdownPhase.QUIESCING, self._quiesce),
            await self._run(ShutdownPhase.DRAINING, self._drain),
            await self._run(ShutdownPhase.FLUSHING, self._flush),
            await self._run(ShutdownPhase.CLOSING, self._close),
        ]
        report = ShutdownReport(
            started_at=started_at,
            phases=tuple(phases),
            discarded_frontier_entries=discarded,
            withdrew_heartbeat=_withdrew(phases),
        )
        self._report = report
        self._log(report)
        return report

    async def _run(self, phase: ShutdownPhase, body: Callable[[], Awaitable[str]]) -> PhaseRecord:
        """Run one phase, absorbing whatever it raises."""
        started = time.perf_counter()
        errors: tuple[str, ...] = ()
        detail = ""
        try:
            detail = await body()
        except CrawlerError as error:
            errors = (f"{type(error).__name__}: {error.message}",)
            detail = "completed with errors"
        except Exception as error:
            # An unexpected exception here is a bug, and it is still not a
            # reason to skip the phases that release resources. It is
            # recorded as loudly as a report allows and the sequence goes on.
            errors = (f"{type(error).__name__}: {error}",)
            detail = "completed with errors"

        record = PhaseRecord(
            phase=phase,
            duration_seconds=time.perf_counter() - started,
            detail=detail,
            errors=errors,
        )
        _logger.log(
            logging.WARNING if errors else logging.INFO,
            "shutdown phase completed",
            extra={
                "phase": phase.value,
                "detail": detail,
                "duration_ms": round(record.duration_seconds * 1000, 3),
                "errors": list(errors),
            },
        )
        return record

    async def _quiesce(self) -> str:
        """Stop the loops that generate work and observe the cluster.

        First, because everything after it is easier once nothing new is
        arriving. Stopping the heartbeat here also means this node's last
        published heartbeat is the one from before the stop began, which is
        what the flush phase then withdraws.

        The crawl loop is **asked** to stop rather than cancelled. Its workers
        finish the pages they are already fetching, which is precisely what
        the drain phase then waits for; cancelling here would abandon exactly
        the work the next phase exists to preserve, and would make the drain
        timeout meaningless because there would never be anything left to
        drain.
        """
        self._root.request_crawl_stop()
        stopped: list[str] = []
        for name, scheduler in self._root.running_schedulers():
            await scheduler.aclose()
            stopped.append(name)
        if not stopped:
            return "asked the crawl loop to finish; no background loops were running"
        return (
            f"asked the crawl loop to finish; stopped {len(stopped)} "
            f"background loop(s): {', '.join(stopped)}"
        )

    async def _drain(self) -> str:
        """Stop accepting peer work, then wait for in-flight work to finish.

        The server is closed first so no *new* envelope is admitted while the
        wait is happening; aiohttp's own cleanup lets the requests already
        being handled complete before the socket goes away, so closing it is
        not the same as dropping them.

        The wait is bounded. Work that has not finished by the deadline is
        abandoned, because a shutdown that waits indefinitely is one an
        orchestrator eventually converts into a kill — which loses strictly
        more than giving up on time would have.
        """
        await self._root.close_inbound()
        remaining = self._in_flight()
        if remaining == 0:
            return "no work in flight; inbound endpoint closed"

        deadline = time.perf_counter() + self._drain_timeout
        while remaining > 0 and time.perf_counter() < deadline:
            await self._sleep(_DRAIN_POLL_SECONDS)
            remaining = self._in_flight()

        if remaining > 0:
            return (
                f"inbound endpoint closed; abandoned {remaining} in-flight item(s) "
                f"after {self._drain_timeout:.1f}s"
            )
        return "inbound endpoint closed; in-flight work finished"

    async def _flush(self) -> str:
        """Write out what must survive the process.

        The list is short, and it is worth being precise about why. Discovered
        URLs are already in Redis, since the Bloom filter is written through
        on every check. Adaptive rates are deliberately per-process — they are
        an observation about how this node's traffic was received, and a
        restarting node re-learns them in a few responses. Queued work is
        already on disk when durability is on, because the frontier journals
        each change as it happens rather than saving at the end: a stop that
        had to write the queue out would lose it to the one kind of stop that
        does not run this code, which is the crash.

        What is left is the **heartbeat**, and withdrawing it is what turns a
        departure peers would have to *detect* into one they simply observe.
        Left in place it expires on its TTL and the cluster spends the whole
        unavailability threshold treating a planned restart as a possible
        failure; removed, the next observation sees the node gone and the
        ring rebuilds at once.
        """
        withdrawn = await self._root.withdraw_heartbeat()
        if not withdrawn:
            return "nothing to flush; this node had not published a heartbeat"
        return "withdrew this node's heartbeat so peers see a clean departure"

    async def _close(self) -> str:
        """Release every socket, session, and pool the node holds.

        Last, because every earlier phase needed at least one of them: the
        drain needed the server, and the flush needed Redis.
        """
        await self._root.aclose()
        return "released http sessions, peer client, and the redis pool"

    async def _queued_urls(self) -> int:
        """Return how many URLs this stop will discard.

        Zero when the frontier is durable, however deep it is: those URLs are
        journalled and the next process recovers them, so counting them as
        discarded would report a loss that did not happen. Without durability
        the whole queue is lost and the whole depth is the honest number.

        Read before anything is stopped, because reading it afterwards would
        report zero for a frontier that had been drained rather than one that
        was empty to begin with.
        """
        if self._root.durable_frontier_if_enabled() is not None:
            return 0
        try:
            snapshot = await self._root.frontier.snapshot()
        except CrawlerError:  # pragma: no cover - the local frontier cannot fail
            return 0
        return snapshot.depth

    def _log(self, report: ShutdownReport) -> None:
        """Record the completed stop."""
        extra = {
            "clean": report.clean,
            "duration_ms": round(report.duration_seconds * 1000, 3),
            "phases": [phase.phase.value for phase in report.phases],
            "discarded_frontier_entries": report.discarded_frontier_entries,
            "withdrew_heartbeat": report.withdrew_heartbeat,
            "errors": list(report.errors),
        }
        if report.clean:
            _logger.info("shutdown complete", extra=extra)
        else:
            _logger.warning("shutdown complete with errors", extra=extra)

    def __repr__(self) -> str:
        return f"GracefulShutdown(stopped={self.stopped}, drain_timeout={self._drain_timeout})"


def _withdrew(phases: list[PhaseRecord]) -> bool:
    """Return whether the flush phase actually removed a heartbeat."""
    for record in phases:
        if record.phase is ShutdownPhase.FLUSHING:
            return record.clean and "withdrew" in record.detail
    return False


async def _async_sleep(seconds: float) -> None:
    """Wait on the event loop. Named so the default is visible in a signature."""
    await asyncio.sleep(seconds)
