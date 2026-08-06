"""Liveness and readiness — two questions an orchestrator asks separately.

The distinction is the one every deployment platform is built around, and
getting it backwards is the classic way to turn a small outage into a large
one.

*Health* asks whether the process is working and should be left alone. A
failing health check gets the process **restarted**.

*Readiness* asks whether it has finished starting and should be sent work. A
failing readiness check gets the process **taken out of rotation** and left
running.

The consequential case is a node whose Redis has gone away. It is degraded —
it cannot see its peers or deduplicate against the cluster — and it is still
serving: it crawls the domains it already holds and still accepts forwarded
envelopes. Reporting that as unhealthy would restart every node in the
cluster simultaneously, all for a fault in a component none of them contains.
So a Redis outage is ``DEGRADED`` and still **ready**, and this module exists
largely to get that one case right.
"""

import asyncio
import time
from typing import TYPE_CHECKING, Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import CheckStatus
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger
from crawler.core.models import CheckReport, OperationalCheck, ReadinessReport, build_report

if TYPE_CHECKING:
    from crawler.bootstrap.composition import CompositionRoot

_logger = get_logger(__name__)

#: Frontier fullness above which the node is reported degraded. Below it the
#: node is absorbing a burst, which is what a bounded queue is for; above it
#: the queue is about to start refusing work and somebody should know before
#: it does rather than after.
_FRONTIER_PRESSURE_RATIO: Final = 0.9

#: Longest a store-backed health check may take before it is called failed.
#:
#: A liveness probe has its own deadline, and a check that outlives it gets
#: the process killed rather than reported. Better to answer "the store did
#: not respond in time", which is both true and actionable, than to answer
#: nothing at all.
CHECK_TIMEOUT_SECONDS: Final = 2.0


@final
class HealthMonitor:
    """Answers the two operational questions about this node.

    Both answers are assembled from checks that are individually cheap and
    individually fallible, and neither answer is cached. A cached health
    check reports the state of the world at some earlier moment, which is
    exactly the wrong thing to hand a system deciding whether to restart the
    process.
    """

    __slots__ = ("_clock", "_root")

    def __init__(self, root: "CompositionRoot", *, clock: Clock | None = None) -> None:
        """Initialise the monitor over an assembled node."""
        self._root = root
        self._clock = clock if clock is not None else system_clock

    async def health(self) -> CheckReport:
        """Return whether this node is working.

        Exactly one check is critical — the coordination store — and even
        that one is critical only in the sense that its failure means the
        node cannot do its *whole* job. See this module's docstring for why
        that still does not make the node unready.
        """
        started = time.perf_counter()
        checks = [
            await self._check_store(),
            self._check_crawl_progress(),
            self._check_frontier_durability(),
            self._check_robots(),
            self._check_eventing(),
            await self._check_frontier_pressure(),
            self._check_cluster_view(),
            await self._check_filter_saturation(),
        ]
        report = build_report(
            "health",
            checks,
            checked_at=self._clock(),
            duration_seconds=time.perf_counter() - started,
        )
        _logger.debug(
            "health evaluated",
            extra={
                "status": report.status.value,
                "checks": {check.name: check.status.value for check in report.checks},
            },
        )
        return report

    async def readiness(self) -> ReadinessReport:
        """Return whether this node has finished starting.

        Four conditions, and two of them can legitimately be *skipped*. A
        node with no peers configured has no forwarding transport to bring
        up, and holding it out of rotation until an unused subsystem started
        would never resolve. Skipped conditions count as satisfied, for that
        reason and only that reason.
        """
        checks = [
            await self._check_repositories_ready(),
            self._check_scheduler_ready(),
            self._check_forwarding_ready(),
            self._check_heartbeat_ready(),
        ]
        report = ReadinessReport(checked_at=self._clock(), checks=tuple(checks))
        _logger.debug(
            "readiness evaluated",
            extra={"ready": report.ready, "pending": list(report.pending)},
        )
        return report

    async def _check_store(self) -> OperationalCheck:
        """Confirm the coordination store answers."""
        started = time.perf_counter()
        redis = self._root.config.redis
        try:
            async with asyncio.timeout(CHECK_TIMEOUT_SECONDS):
                reachable = await self._root.health_check()
        except TimeoutError:
            return OperationalCheck(
                name="coordination-store",
                status=CheckStatus.FAILED,
                detail=(
                    f"redis at {redis.host}:{redis.port} did not answer within "
                    f"{CHECK_TIMEOUT_SECONDS:.0f}s"
                ),
                remedy="see the Redis unavailable runbook; the node keeps crawling what it holds",
                duration_seconds=time.perf_counter() - started,
            )
        except (CrawlerError, RuntimeError) as error:
            return OperationalCheck(
                name="coordination-store",
                status=CheckStatus.FAILED,
                detail=f"cannot reach redis at {redis.host}:{redis.port} — {_describe(error)}",
                remedy="see the Redis unavailable runbook; the node keeps crawling what it holds",
                duration_seconds=time.perf_counter() - started,
            )
        elapsed = time.perf_counter() - started
        if not reachable:
            return OperationalCheck(
                name="coordination-store",
                status=CheckStatus.FAILED,
                detail=f"redis at {redis.host}:{redis.port} did not answer a ping",
                remedy="see the Redis unavailable runbook; the node keeps crawling what it holds",
                duration_seconds=elapsed,
            )
        return OperationalCheck(
            name="coordination-store",
            status=CheckStatus.PASSED,
            detail=f"redis answered in {elapsed * 1000:.1f} ms",
            duration_seconds=elapsed,
        )

    def _check_crawl_progress(self) -> OperationalCheck:
        """Confirm the crawl loop is running and has work moving through it.

        Health is the ability to do useful work, and for a crawler that means
        pages. A node whose loop has stopped answers every other check
        perfectly: Redis responds, the ring is populated, the frontier is
        fine — and it is fetching nothing. This is the check that says so.

        **Never critical, and deliberately so.** A crawler that has fetched
        nothing yet is a crawler that has just started, and one whose loop has
        stopped still holds a frontier, still answers peers, and still belongs
        in the ring. Restarting it would move its domains onto nodes that are
        no more able to crawl them, turning one node's fault into a
        cluster-wide rebalance. Degraded is the honest report.

        Skipped, not failed, on a node that never started a crawl loop. That
        is a coordination-only node, which is a legitimate way to run one.
        """
        loop = self._root.crawl_loop_if_built()
        if loop is None:
            return OperationalCheck(
                name="crawl-progress",
                status=CheckStatus.SKIPPED,
                detail="this node is not running a crawl loop",
                critical=False,
            )
        progress = loop.progress()
        if not loop.running:
            return OperationalCheck(
                name="crawl-progress",
                status=CheckStatus.FAILED,
                detail=(
                    f"the crawl loop is not running; {progress.pages_fetched:,} page(s) "
                    "were fetched before it stopped"
                ),
                remedy="check the log for a crawl worker that stopped, then restart the node",
                critical=False,
            )
        if not progress.making_progress:
            return OperationalCheck(
                name="crawl-progress",
                status=CheckStatus.WARNED,
                detail=(
                    f"{loop.concurrency} crawl worker(s) running and nothing crawled yet "
                    f"after {progress.iterations:,} iteration(s)"
                ),
                remedy="normal just after startup; if it persists, check seeds and ring membership",
                critical=False,
            )
        return OperationalCheck(
            name="crawl-progress",
            status=CheckStatus.PASSED,
            detail=(
                f"{progress.pages_fetched:,} page(s) fetched, "
                f"{progress.links_accepted:,} new link(s) accepted, "
                f"{progress.in_flight} in flight"
            ),
            critical=False,
        )

    def _check_frontier_durability(self) -> OperationalCheck:
        """Confirm the frontier journal is readable and reporting.

        Skipped on a node with an in-memory frontier: running without
        durability is a legitimate configuration, and reporting it as a fault
        would make every test node and every throwaway run look broken.

        Never critical. A journal that cannot be read is a serious problem —
        this node's queue will not survive its next restart — but the node is
        crawling *now*, and restarting it over a storage fault is the one
        action guaranteed to cash in exactly the loss being warned about.
        """
        durable = self._root.durable_frontier_if_enabled()
        if durable is None:
            return OperationalCheck(
                name="frontier-durability",
                status=CheckStatus.SKIPPED,
                detail="this node's frontier is in memory; queued work will not survive a restart",
                critical=False,
            )
        try:
            stored = durable.storage_bytes()
            in_flight = durable.in_flight_count()
        except CrawlerError as error:
            return OperationalCheck(
                name="frontier-durability",
                status=CheckStatus.FAILED,
                detail=f"the frontier journal cannot be read — {_describe(error)}",
                remedy=(
                    "queued work will not survive a restart; check disk space and permissions "
                    "on the journal path before restarting this node"
                ),
                critical=False,
            )
        recovered = durable.recovery
        restored = "" if recovered is None else f", {recovered.total} restored at startup"
        return OperationalCheck(
            name="frontier-durability",
            status=CheckStatus.PASSED,
            detail=(
                f"journalling to {durable.storage_path} "
                f"({stored / 1024:.0f} KiB, {in_flight} dispatched URL(s) recoverable{restored})"
            ),
            critical=False,
        )

    def _check_eventing(self) -> OperationalCheck:
        """Report whether event dispatch is keeping up with the crawl.

        Skipped when eventing is off. Never critical, and warns on exactly
        two conditions: dropped events — the queue overflowed, so the stream
        has holes — and subscriber failures, which mean an observer is
        broken. Everything else is the plumbing working, however large the
        counts, and a healthy stream carrying a million events needs no more
        attention than one carrying ten.
        """
        dispatcher = self._root.event_dispatcher
        if dispatcher is None:
            return OperationalCheck(
                name="event-dispatch",
                status=CheckStatus.SKIPPED,
                detail="event dispatch is switched off; events exist only as log records",
                critical=False,
            )
        snapshot = dispatcher.snapshot()
        summary = (
            f"{snapshot.published:,} published, {snapshot.dispatched:,} dispatched "
            f"({snapshot.mode}), {len(snapshot.subscribers)} subscriber(s)"
        )
        if snapshot.dropped or snapshot.subscriber_failures:
            troubles: list[str] = []
            if snapshot.dropped:
                troubles.append(f"{snapshot.dropped:,} event(s) dropped at a full queue")
            if snapshot.subscriber_failures:
                troubles.append(f"{snapshot.subscriber_failures:,} subscriber failure(s)")
            return OperationalCheck(
                name="event-dispatch",
                status=CheckStatus.WARNED,
                detail=f"{'; '.join(troubles)} — {summary}",
                remedy=(
                    "for drops, raise CRAWLER_EVENTS_QUEUE_CAPACITY or investigate the slow "
                    "subscriber named by event_subscriber_seconds_total; for failures, read "
                    "the traceback logged at the subscriber's first failure"
                ),
                critical=False,
            )
        return OperationalCheck(
            name="event-dispatch",
            status=CheckStatus.PASSED,
            detail=summary,
            critical=False,
        )

    def _check_robots(self) -> OperationalCheck:
        """Report what robots enforcement is doing on this node.

        Skipped when enforcement is off, and skipped when it is on but nothing
        has crawled yet — a node that has asked no questions has no answers,
        and reporting that as a fault would fail every node during startup.

        Never critical, and warns in exactly one situation: retrievals are
        failing *and* the node denies on unreachable, which is the combination
        that silently stops a crawl. Every other shape of these numbers is the
        protocol working. A high denial count is a restrictive site, not a
        broken crawler, and restarting the process would change nothing about
        either.
        """
        policy = self._root.robots_policy_if_built()
        if policy is None:
            detail = (
                "robots.txt enforcement is switched off; this node will fetch URLs hosts have "
                "asked it not to"
                if not self._root.config.robots.enabled
                else "robots.txt enforcement is enabled; this node has not crawled yet"
            )
            return OperationalCheck(
                name="robots",
                status=CheckStatus.SKIPPED,
                detail=detail,
                critical=False,
            )
        snapshot = policy.snapshot()
        summary = (
            f"{snapshot.evaluations:,} url(s) evaluated, {snapshot.denied:,} denied; "
            f"{snapshot.cached_origins:,} origin(s) cached"
        )
        if snapshot.fetch_failures and self._root.config.robots.denies_when_unreachable:
            return OperationalCheck(
                name="robots",
                status=CheckStatus.WARNED,
                detail=(
                    f"{snapshot.fetch_failures:,} robots.txt retrieval(s) failed and this node "
                    f"denies on unreachable, so whole hosts are being withheld — {summary}"
                ),
                remedy=(
                    "check outbound access to those hosts; lower CRAWLER_ROBOTS_TTL_SECONDS to "
                    "retry sooner, or set CRAWLER_ROBOTS_ON_UNREACHABLE=allow if crawling them "
                    "without their rules is acceptable"
                ),
                critical=False,
            )
        return OperationalCheck(
            name="robots",
            status=CheckStatus.PASSED,
            detail=summary,
            critical=False,
        )

    async def _check_frontier_pressure(self) -> OperationalCheck:
        """Confirm the queue has room left.

        Never critical. A full frontier is *backpressure working* — the node
        refuses new work with a 503 the sender retries — so it is a thing to
        report and emphatically not a reason to restart the process that is
        correctly applying it.
        """
        frontier = self._root.frontier
        depth = await frontier.size()
        capacity = self._root.config.frontier.max_size
        ratio = depth / capacity if capacity else 0.0
        if ratio >= _FRONTIER_PRESSURE_RATIO:
            return OperationalCheck(
                name="frontier-pressure",
                status=CheckStatus.WARNED,
                detail=(
                    f"frontier is {ratio:.0%} full ({depth:,} of {capacity:,}); it will start "
                    "refusing forwarded work with 503 when it fills"
                ),
                critical=False,
                remedy="see the high latency runbook; peers will retry refused work",
            )
        return OperationalCheck(
            name="frontier-pressure",
            status=CheckStatus.PASSED,
            detail=f"{depth:,} of {capacity:,} queued ({ratio:.0%})",
            critical=False,
        )

    def _check_cluster_view(self) -> OperationalCheck:
        """Confirm this node has a current picture of its peers."""
        health = self._root.recovery_coordinator.health
        if health is None:
            return OperationalCheck(
                name="cluster-view",
                status=CheckStatus.SKIPPED,
                detail="no observation has completed yet",
                critical=False,
            )
        if health.unavailable_nodes:
            names = ", ".join(node.value for node in health.unavailable_nodes)
            return OperationalCheck(
                name="cluster-view",
                status=CheckStatus.WARNED,
                detail=f"{health.unavailable_count} node(s) concluded unavailable: {names}",
                critical=False,
                remedy="see the node unavailable runbook",
            )
        if health.suspected_nodes:
            names = ", ".join(node.value for node in health.suspected_nodes)
            return OperationalCheck(
                name="cluster-view",
                status=CheckStatus.WARNED,
                detail=f"{health.suspected_count} node(s) suspected: {names}",
                critical=False,
                remedy="usually transient; see the node unavailable runbook if it persists",
            )
        return OperationalCheck(
            name="cluster-view",
            status=CheckStatus.PASSED,
            detail=f"{health.healthy_count} node(s) healthy",
            critical=False,
        )

    async def _check_filter_saturation(self) -> OperationalCheck:
        """Confirm the seen-URL filter is still discriminating.

        A saturated Bloom filter does not fail; it starts reporting unseen
        URLs as seen, and the crawl quietly stops discovering pages. Nothing
        else would report that, which is why it is a health check rather than
        only a metric.
        """
        target = self._root.config.bloom_filter.false_positive_rate
        try:
            async with asyncio.timeout(CHECK_TIMEOUT_SECONDS):
                snapshot = await self._root.bloom_repository.snapshot()
        except TimeoutError:
            return OperationalCheck(
                name="url-filter",
                status=CheckStatus.SKIPPED,
                detail=f"could not be read within {CHECK_TIMEOUT_SECONDS:.0f}s",
                critical=False,
            )
        except (CrawlerError, RuntimeError) as error:
            return OperationalCheck(
                name="url-filter",
                status=CheckStatus.SKIPPED,
                detail=f"could not be read — {_describe(error)}",
                critical=False,
            )
        if snapshot.is_over_capacity(target):
            return OperationalCheck(
                name="url-filter",
                status=CheckStatus.WARNED,
                detail=(
                    f"filter is {snapshot.fill_ratio:.1%} full and its error rate "
                    f"({snapshot.estimated_false_positive_rate:.4f}) has passed the configured "
                    f"target ({target:.4f}); real URLs are being discarded as duplicates"
                ),
                critical=False,
                remedy="see the high Bloom occupancy runbook",
            )
        return OperationalCheck(
            name="url-filter",
            status=CheckStatus.PASSED,
            detail=(
                f"{snapshot.fill_ratio:.1%} full, error rate "
                f"{snapshot.estimated_false_positive_rate:.4f} against a {target:.4f} target"
            ),
            critical=False,
        )

    async def _check_repositories_ready(self) -> OperationalCheck:
        """Confirm the repositories can complete a read."""
        try:
            async with asyncio.timeout(CHECK_TIMEOUT_SECONDS):
                await self._root.ring_membership_repository.list_nodes()
        except TimeoutError:
            return OperationalCheck(
                name="repositories",
                status=CheckStatus.FAILED,
                detail=f"repositories did not answer within {CHECK_TIMEOUT_SECONDS:.0f}s",
            )
        except (CrawlerError, RuntimeError) as error:
            return OperationalCheck(
                name="repositories",
                status=CheckStatus.FAILED,
                detail=f"repositories cannot read — {_describe(error)}",
            )
        return OperationalCheck(
            name="repositories",
            status=CheckStatus.PASSED,
            detail="initialised and answering",
        )

    def _check_scheduler_ready(self) -> OperationalCheck:
        """Confirm the background loops that keep the node in the cluster run.

        "Scheduler started" means these loops, not the dispatch scheduler.
        The dispatch scheduler is a plain object that exists from
        construction and has nothing to start; what a node genuinely has to
        *begin doing* before it is part of a cluster is publish and observe.
        """
        running = {name for name, _ in self._root.running_schedulers()}
        if not running:
            return OperationalCheck(
                name="scheduler",
                status=CheckStatus.FAILED,
                detail="no background loops are running; the node is not participating yet",
            )
        missing = {"heartbeat", "membership"} - running
        if missing:
            return OperationalCheck(
                name="scheduler",
                status=CheckStatus.FAILED,
                detail=f"still starting; {', '.join(sorted(missing))} loop(s) not yet running",
            )
        return OperationalCheck(
            name="scheduler",
            status=CheckStatus.PASSED,
            detail=f"{len(running)} background loop(s) running",
        )

    def _check_forwarding_ready(self) -> OperationalCheck:
        """Confirm the node can receive work from peers, if it has any."""
        if not self._root.config.forwarding.peers:
            return OperationalCheck(
                name="forwarding-transport",
                status=CheckStatus.SKIPPED,
                detail="no peers configured; nothing forwards to this node",
            )
        server = self._root.forwarding_server_if_built()
        if server is None or not server.running:
            return OperationalCheck(
                name="forwarding-transport",
                status=CheckStatus.FAILED,
                detail="the enqueue endpoint is not listening; peers cannot deliver work here",
            )
        return OperationalCheck(
            name="forwarding-transport",
            status=CheckStatus.PASSED,
            detail=f"enqueue endpoint listening on port {server.port}",
        )

    def _check_heartbeat_ready(self) -> OperationalCheck:
        """Confirm this node has announced itself at least once.

        A node whose heartbeat has never been published is invisible to its
        peers, so no work will be routed to it however healthy it is. That
        makes it not ready, in the precise sense the word has.
        """
        publisher = self._root.heartbeat_publisher_if_built()
        if publisher is None or publisher.sequence == 0:
            return OperationalCheck(
                name="heartbeat",
                status=CheckStatus.FAILED,
                detail="this node has not published a heartbeat yet; peers cannot see it",
            )
        return OperationalCheck(
            name="heartbeat",
            status=CheckStatus.PASSED,
            detail=f"{publisher.sequence} heartbeat(s) published",
        )

    def __repr__(self) -> str:
        return f"HealthMonitor(node_id={self._root.config.crawler.node_id!r})"


def _describe(error: Exception) -> str:
    """Return a short description of a failure, whatever kind it is.

    A ``RuntimeError`` here means a subsystem was closed under the poll — a
    scrape racing a shutdown — which is a real operational condition rather
    than a storage fault, and is worth saying in the same field.
    """
    if isinstance(error, CrawlerError):
        return error.message
    return str(error)
