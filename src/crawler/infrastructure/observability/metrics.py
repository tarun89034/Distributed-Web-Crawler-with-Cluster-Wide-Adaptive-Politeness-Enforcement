"""Operational metrics, gathered from state the crawler already keeps.

Every number here is read from a snapshot some component already produces for
its own reasons. Nothing is counted specially for this module, nothing is
sampled on the hot path, and no crawl decision depends on whether anyone is
scraping — which is the property that makes it safe to say metrics changed no
behaviour.

The exposition format is Prometheus text, because it is what a deployment
will already have something pointed at and because it is trivial to produce
without a dependency. The choice costs one rendering function and buys
compatibility with every scraper, dashboard, and alerting rule an operator
already owns.

**Counters versus gauges matters here.** A counter only ever rises and the
scraper differentiates it; a gauge is a level read at an instant. Exposing
"requests per second" as a gauge would mean this module choosing an averaging
window, and every dashboard would then be stuck with that choice. Exposing
the underlying counter instead lets whoever is asking pick their own window,
which is why there is no rate anywhere below.
"""

import asyncio
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger

if TYPE_CHECKING:
    from crawler.bootstrap.composition import CompositionRoot

_logger = get_logger(__name__)

#: Prefix on every metric, so a scraper pulling several services apart can
#: select this one with a single expression.
NAMESPACE: Final = "crawler"

#: Longest any one metric source may take before it is abandoned.
#:
#: The store-backed sources retry with backoff, which is right on the crawl
#: path and wrong here: against an unreachable Redis the full budget is
#: several seconds, and a scrape that blocks for several seconds is one a
#: scraper times out and retries — piling up connections against the store
#: that is already in trouble. A bounded source becomes one recorded error
#: and a report that still arrives.
SOURCE_TIMEOUT_SECONDS: Final = 2.0


@dataclass(frozen=True, slots=True, kw_only=True)
class Metric:
    """One exposed measurement.

    Attributes:
        name: Metric name, without the namespace prefix.
        value: The measurement.
        kind: ``counter`` or ``gauge``. Determines how a scraper reads it,
            and is wrong to guess: differentiating a gauge produces noise,
            and reading a counter as a level produces a number that only ever
            climbs.
        help_text: What the number means, in a sentence. Shipped with the
            metric because the person reading a dashboard at 3am is rarely
            the person who added it.
        labels: Label name to value. Kept small deliberately — a label with
            unbounded values, like a domain name, multiplies series until the
            scraper falls over, so per-domain figures are aggregated here
            rather than exposed individually.
    """

    name: str
    value: float
    kind: str
    help_text: str
    labels: Mapping[str, str] = field(default_factory=dict)

    @property
    def qualified_name(self) -> str:
        """The metric's full name, including the namespace."""
        return f"{NAMESPACE}_{self.name}"


@dataclass(frozen=True, slots=True, kw_only=True)
class MetricsSnapshot:
    """Every metric, as of one instant.

    Attributes:
        collected_at: When collection ran.
        metrics: The measurements, in collection order.
        duration_seconds: How long collection took. Exposed as a metric of
            its own as well: a scrape that has become slow is usually one
            waiting on the coordination store, and knowing that from the
            metrics themselves saves an investigation.
        errors: Sources that could not be read. Collection never fails as a
            whole — a metrics endpoint that returns nothing because one
            subsystem is down is useless exactly when it is needed — so a
            failed source is recorded and the rest are still reported.
    """

    collected_at: datetime
    metrics: tuple[Metric, ...] = ()
    duration_seconds: float = 0.0
    errors: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        """Whether every source could be read."""
        return not self.errors

    def value(self, name: str) -> float | None:
        """Return the value of ``name``, or ``None`` if it was not collected."""
        for metric in self.metrics:
            if metric.name == name:
                return metric.value
        return None

    def names(self) -> tuple[str, ...]:
        """Return every collected metric name, in collection order."""
        return tuple(metric.name for metric in self.metrics)


@final
class MetricsCollector:
    """Reads the crawler's own snapshots and turns them into metrics.

    Grouped by the subsystem each figure comes from, and every group is
    independently fallible: a Redis outage costs the Bloom occupancy gauge
    and leaves the frontier depth, the ring size, and the adaptive rates
    exactly as informative as they were. That is deliberate — the moment a
    scrape is most valuable is the moment something is broken, and an
    all-or-nothing collector is empty precisely then.

    Only the Bloom occupancy touches the network. Everything else is local
    state read under no lock, so a scrape costs microseconds and cannot
    interfere with a crawl.
    """

    __slots__ = ("_clock", "_root")

    def __init__(self, root: "CompositionRoot", *, clock: Clock | None = None) -> None:
        """Initialise the collector over an assembled node."""
        self._root = root
        self._clock = clock if clock is not None else system_clock

    async def collect(self) -> MetricsSnapshot:
        """Gather every metric this node can report."""
        started = time.perf_counter()
        metrics: list[Metric] = []
        errors: list[str] = []

        for source, gather in (
            ("crawl", self._crawl_metrics),
            ("frontier", self._frontier_metrics),
            ("frontier-durability", self._durability_metrics),
            ("retry", self._retry_metrics),
            ("robots", self._robots_metrics),
            ("events", self._event_metrics),
            ("politeness", self._politeness_metrics),
            ("adaptive-rate", self._rate_metrics),
            ("ring", self._ring_metrics),
            ("cluster", self._cluster_metrics),
            ("forwarding", self._forwarding_metrics),
            ("bloom", self._bloom_metrics),
        ):
            try:
                async with asyncio.timeout(SOURCE_TIMEOUT_SECONDS):
                    metrics.extend(await gather())
            except TimeoutError:
                errors.append(f"{source}: timed out after {SOURCE_TIMEOUT_SECONDS:.0f}s")
                _logger.warning(
                    "metric source timed out",
                    extra={"source": source, "timeout_seconds": SOURCE_TIMEOUT_SECONDS},
                )
            # RuntimeError covers a poll arriving while shutdown releases the
            # pool underneath it. The provider calls that a wiring bug and
            # refuses rather than dressing it up as a storage failure, so a
            # surface polled precisely while things go away must treat it as
            # one more way a source can be unavailable.
            except (CrawlerError, RuntimeError) as error:
                errors.append(f"{source}: {_describe(error)}")
                _logger.warning(
                    "metric source unavailable",
                    extra={"source": source, "error": type(error).__name__},
                )

        elapsed = time.perf_counter() - started
        metrics.append(
            Metric(
                name="metrics_collection_seconds",
                value=elapsed,
                kind="gauge",
                help_text="How long the most recent metrics collection took.",
            )
        )
        metrics.append(
            Metric(
                name="metrics_sources_failed",
                value=float(len(errors)),
                kind="gauge",
                help_text="Metric sources that could not be read on the most recent collection.",
            )
        )
        return MetricsSnapshot(
            collected_at=self._clock(),
            metrics=tuple(metrics),
            duration_seconds=elapsed,
            errors=tuple(errors),
        )

    async def _crawl_metrics(self) -> list[Metric]:
        """What the crawl loop has actually done.

        The metrics that answer "is this node doing its job", as distinct from
        the frontier gauges below, which answer "does it have anything to do".
        A node with a deep frontier and a flat ``pages_fetched`` is the
        failure these two together make visible and neither shows alone.

        Empty when no crawl loop was ever built. Reporting zeros instead would
        make a coordination-only node indistinguishable from a crawling node
        that has fetched nothing, which is precisely the alarming case.
        """
        loop = self._root.crawl_loop_if_built()
        if loop is None:
            return []
        progress = loop.progress()
        metrics = [
            Metric(
                name="crawl_iterations_total",
                value=float(progress.iterations),
                kind="counter",
                help_text="Turns of the crawl loop since this node started, idle ones included.",
            ),
            Metric(
                name="crawl_idle_iterations_total",
                value=float(progress.idle_iterations),
                kind="counter",
                help_text="Turns that found nothing dispatchable.",
            ),
            Metric(
                name="pages_fetched_total",
                value=float(progress.pages_fetched),
                kind="counter",
                help_text="Responses obtained, whatever their status.",
            ),
            Metric(
                name="pages_failed_total",
                value=float(progress.pages_failed),
                kind="counter",
                help_text="Crawl iterations that ended in a failure of any stage.",
            ),
            Metric(
                name="links_discovered_total",
                value=float(progress.links_discovered),
                kind="counter",
                help_text="Links seen in parsed documents, repeats included.",
            ),
            Metric(
                name="links_accepted_total",
                value=float(progress.links_accepted),
                kind="counter",
                help_text="Discovered links deduplication reported as new.",
            ),
            Metric(
                name="links_routed_total",
                value=float(progress.links_routed),
                kind="counter",
                help_text="New links queued on this node.",
            ),
            Metric(
                name="links_forwarded_total",
                value=float(progress.links_forwarded),
                kind="counter",
                help_text="New links handed to the node that owns them.",
            ),
            Metric(
                name="links_dropped_total",
                value=float(progress.links_dropped),
                kind="counter",
                help_text="Discovered links that reached no frontier at all.",
            ),
            Metric(
                name="crawl_in_flight",
                value=float(progress.in_flight),
                kind="gauge",
                help_text="Crawl iterations executing right now.",
            ),
            Metric(
                name="crawl_workers",
                value=float(loop.concurrency),
                kind="gauge",
                help_text="Iterations this node will run at once.",
            ),
        ]
        metrics.extend(
            [
                Metric(
                    name="pages_robots_denied_total",
                    value=float(progress.pages_robots_denied),
                    kind="counter",
                    help_text=(
                        "Dispatched URLs that were never requested because robots.txt forbids "
                        "them. Not a failure — the crawler asked and obeyed."
                    ),
                ),
                Metric(
                    name="pages_nofollow_total",
                    value=float(progress.pages_nofollow),
                    kind="counter",
                    help_text="Pages whose links were withheld because the page declared nofollow.",
                ),
                Metric(
                    name="pages_noindex_total",
                    value=float(progress.pages_noindex),
                    kind="counter",
                    help_text=(
                        "Pages that declared noindex. Recorded only: this crawler maintains no "
                        "index, so nothing further follows from the directive."
                    ),
                ),
                Metric(
                    name="canonical_honoured_total",
                    value=float(progress.canonical_honoured),
                    kind="counter",
                    help_text=(
                        "Canonical claims believed: a page named another URL on its own host."
                    ),
                ),
                Metric(
                    name="canonical_placed_total",
                    value=float(progress.canonical_placed),
                    kind="counter",
                    help_text=(
                        "Honoured canonical claims that queued a URL. Lower than "
                        "canonical_honoured_total whenever the named URL had been seen already, "
                        "which is the ordinary case rather than a problem."
                    ),
                ),
                Metric(
                    name="canonical_rejected_total",
                    value=float(progress.canonical_rejected),
                    kind="counter",
                    help_text=(
                        "Canonical claims refused for naming a host the page does not serve. "
                        "Every refusal has this one cause. A host driving this upward is either "
                        "misconfigured or trying to bar URLs it does not own from the crawl."
                    ),
                ),
                Metric(
                    name="canonical_self_referential_total",
                    value=float(progress.canonical_self),
                    kind="counter",
                    help_text=(
                        "Canonical claims naming the page itself. Asks for nothing and is "
                        "counted only so the other three read against the volume of pages "
                        "carrying the tag at all — most of them."
                    ),
                ),
            ]
        )
        mean_fetch = progress.mean_fetch_seconds
        if mean_fetch is not None:
            metrics.append(
                Metric(
                    name="fetch_seconds_mean",
                    value=mean_fetch,
                    kind="gauge",
                    help_text="Mean fetch time across every page this node has fetched.",
                )
            )
        return metrics

    async def _retry_metrics(self) -> list[Metric]:
        """What retrying has cost and what it has bought.

        Read from the crawl loop rather than from the retry policy, because
        the loop is the only thing that sees both halves: the policy knows how
        many retries it ordered and can never know whether any of them worked.

        Empty on a node that is not retrying *or* not crawling, on the same
        principle as the robots group above: zeros here would say "this node
        retries and has never needed to", which is a different claim from
        "this node does not retry" and must not be readable off one that does
        not.

        The pair to watch together is ``retry_successes_total`` against
        ``retries_exhausted_total``. Retries that succeed are the feature
        working; retries that exhaust are requests spent to conclude a host is
        down. A node where the second grows and the first does not is paying
        ``max_attempts`` times over for every failure and recovering nothing.
        """
        if self._root.fetch_retry_policy is None:
            return []
        loop = self._root.crawl_loop_if_built()
        if loop is None:
            return []
        progress = loop.progress()
        metrics = [
            Metric(
                name="retries_scheduled_total",
                value=float(progress.retries_scheduled),
                kind="counter",
                help_text="Failed fetches that were requeued for another attempt.",
            ),
            Metric(
                name="retries_exhausted_total",
                value=float(progress.retries_exhausted),
                kind="counter",
                help_text=(
                    "URLs given up after their last permitted attempt. Distinct from a URL "
                    "that was never retried: this one spent the whole budget."
                ),
            ),
            Metric(
                name="retry_attempts_total",
                value=float(progress.retry_attempts),
                kind="counter",
                help_text="Crawl iterations that were themselves repeat attempts.",
            ),
            Metric(
                name="retry_successes_total",
                value=float(progress.retry_successes),
                kind="counter",
                help_text="Repeat attempts that went on to fetch and place a page.",
            ),
            Metric(
                name="retry_failures_total",
                value=float(progress.retry_failures),
                kind="counter",
                help_text="Repeat attempts that failed again.",
            ),
            Metric(
                name="retry_queue_depth",
                value=float(progress.retries_pending),
                kind="gauge",
                help_text=("Retries scheduled that have not yet come back round to be attempted."),
            ),
            Metric(
                name="retry_max_attempts",
                value=float(self._root.fetch_retry_policy.max_attempts),
                kind="gauge",
                help_text="Total attempts this node permits per URL, the first included.",
            ),
        ]
        mean_delay = progress.mean_retry_delay_seconds
        if mean_delay is not None:
            metrics.append(
                Metric(
                    name="retry_delay_seconds_mean",
                    value=mean_delay,
                    kind="gauge",
                    help_text="Mean backoff scheduled across every retry this node ordered.",
                )
            )
        return metrics

    async def _robots_metrics(self) -> list[Metric]:
        """What the robots policy has decided, and how much it had to ask.

        Empty on a node not enforcing ``robots.txt``. Reporting zeros there
        would say "enforcement is running and has denied nothing", which is
        precisely the claim an operator must not be able to read off a node
        that is enforcing nothing at all.

        ``robots_cache_misses`` above ``robots_requests`` is the single-flight
        collapse working: several workers wanted the same host's rules and one
        request served them all.
        """
        policy = self._root.robots_policy_if_built()
        if policy is None:
            return []
        snapshot = policy.snapshot()
        metrics = [
            Metric(
                name="robots_evaluations_total",
                value=float(snapshot.evaluations),
                kind="counter",
                help_text="URLs the robots policy has been asked about.",
            ),
            Metric(
                name="robots_allowed_total",
                value=float(snapshot.allowed),
                kind="counter",
                help_text="Of those, the ones it permitted.",
            ),
            Metric(
                name="robots_denied_total",
                value=float(snapshot.denied),
                kind="counter",
                help_text="Of those, the ones it refused.",
            ),
            Metric(
                name="robots_cache_hits_total",
                value=float(snapshot.cache_hits),
                kind="counter",
                help_text="Evaluations answered from rules already held.",
            ),
            Metric(
                name="robots_cache_misses_total",
                value=float(snapshot.cache_misses),
                kind="counter",
                help_text="Evaluations that had to wait for a robots.txt retrieval.",
            ),
            Metric(
                name="robots_requests_total",
                value=float(snapshot.fetches),
                kind="counter",
                help_text=(
                    "robots.txt retrievals actually issued. Below the miss count by however "
                    "many concurrent misses collapsed onto one request."
                ),
            ),
            Metric(
                name="robots_fetch_failures_total",
                value=float(snapshot.fetch_failures),
                kind="counter",
                help_text=(
                    "Retrievals that produced no usable rules. Under the default "
                    "CRAWLER_ROBOTS_ON_UNREACHABLE, each one withholds a whole host."
                ),
            ),
            Metric(
                name="robots_evictions_total",
                value=float(snapshot.evictions),
                kind="counter",
                help_text=(
                    "Origins dropped to stay inside the cache bound. Persistently rising means "
                    "the crawl spans more origins than CRAWLER_ROBOTS_CACHE_SIZE holds, and "
                    "rules are being re-retrieved."
                ),
            ),
            Metric(
                name="robots_cached_origins",
                value=float(snapshot.cached_origins),
                kind="gauge",
                help_text="Origins whose rules this node currently holds.",
            ),
            Metric(
                name="crawl_delay_active",
                value=float(snapshot.origins_with_crawl_delay),
                kind="gauge",
                help_text="Held origins that ask for an interval between requests.",
            ),
        ]
        ratio = snapshot.hit_ratio
        if ratio is not None:
            metrics.append(
                Metric(
                    name="robots_cache_hit_ratio",
                    value=ratio,
                    kind="gauge",
                    help_text="Fraction of robots evaluations answered without any retrieval.",
                )
            )
        return metrics

    async def _frontier_metrics(self) -> list[Metric]:
        """How much work is queued on this node."""
        snapshot = await self._root.frontier.snapshot()
        metrics = [
            Metric(
                name="frontier_depth",
                value=float(snapshot.depth),
                kind="gauge",
                help_text="URLs currently queued on this node.",
            ),
            Metric(
                name="frontier_capacity",
                value=float(snapshot.capacity),
                kind="gauge",
                help_text="Maximum URLs this node's frontier will hold before refusing more.",
            ),
        ]
        if snapshot.oldest_entry_age_seconds is not None:
            # Queue latency, which is the operational signal: a rising oldest
            # age means work is arriving faster than politeness lets it out.
            metrics.append(
                Metric(
                    name="frontier_oldest_entry_seconds",
                    value=snapshot.oldest_entry_age_seconds,
                    kind="gauge",
                    help_text="How long the longest-waiting queued URL has been waiting.",
                )
            )
        for priority, count in snapshot.counts_by_priority.items():
            metrics.append(
                Metric(
                    name="frontier_depth_by_priority",
                    value=float(count),
                    kind="gauge",
                    help_text="URLs queued at each base priority.",
                    labels={"priority": priority.name.lower()},
                )
            )
        return metrics

    async def _durability_metrics(self) -> list[Metric]:
        """What the frontier journal holds, and what it recovered.

        Empty on a node with an in-memory frontier. Reporting zeros there
        would say "durability is working and nothing is stored", which is the
        opposite of the truth and exactly the confusion this surface exists to
        prevent.

        The recovery figures do not change after startup. That is what makes
        them worth exposing: a node reporting a large
        ``frontier_recovered_total`` restarted with work outstanding, and one
        reporting zero came up clean — a distinction that is otherwise gone
        the moment the startup log rolls away.
        """
        durable = self._root.durable_frontier_if_enabled()
        if durable is None:
            return []
        metrics = [
            Metric(
                name="frontier_durable",
                value=1.0,
                kind="gauge",
                help_text="Whether queued work on this node survives the process.",
            ),
            Metric(
                name="frontier_enqueued_total",
                value=float(durable.enqueued_total),
                kind="counter",
                help_text="URLs accepted into the frontier since this process started.",
            ),
            Metric(
                name="frontier_dequeued_total",
                value=float(durable.dequeued_total),
                kind="counter",
                help_text="URLs dispatched out of the frontier since this process started.",
            ),
            Metric(
                name="frontier_storage_bytes",
                value=float(durable.storage_bytes()),
                kind="gauge",
                help_text="Disk occupied by the frontier journal.",
            ),
            Metric(
                name="frontier_in_flight_journalled",
                value=float(durable.in_flight_count()),
                kind="gauge",
                help_text=(
                    "Dispatched URLs the journal still remembers, and would restore on a crash."
                ),
            ),
        ]
        recovery = durable.recovery
        if recovery is not None:
            metrics.extend(
                [
                    Metric(
                        name="frontier_recovered_total",
                        value=float(recovery.total),
                        kind="counter",
                        help_text="URLs restored from the journal when this process started.",
                    ),
                    Metric(
                        name="frontier_reclaimed_in_flight_total",
                        value=float(recovery.in_flight_reclaimed),
                        kind="counter",
                        help_text=(
                            "Of those, ones dispatched but never confirmed finished — "
                            "restored, and some fetched a second time."
                        ),
                    ),
                    Metric(
                        name="frontier_recovery_seconds",
                        value=recovery.duration_seconds,
                        kind="gauge",
                        help_text="How long recovering the journal took at startup.",
                    ),
                ]
            )
        return metrics

    async def _event_metrics(self) -> list[Metric]:
        """What the event stream carried, and how delivery is keeping up.

        Empty on a node with eventing disabled — the usual rule: zeros would
        say "dispatch is running and nothing flowed", which is the opposite
        of the truth.

        Two families. The dispatcher's own counters say whether the *plumbing*
        is healthy — a growing gap between published and dispatched is a
        backlog, drops mean the queue overflowed, subscriber failures mean an
        observer is broken. The per-type counts from the metrics subscriber
        say what the stream actually *carried*, which is the operational
        narrative: a thousand events of ``FetchCompleted`` and a thousand of
        ``FetchFailed`` are very different crawls.
        """
        dispatcher = self._root.event_dispatcher
        if dispatcher is None:
            return []
        snapshot = dispatcher.snapshot()
        metrics = [
            Metric(
                name="events_published_total",
                value=float(snapshot.published),
                kind="counter",
                help_text="Domain events accepted from publishers.",
            ),
            Metric(
                name="events_dispatched_total",
                value=float(snapshot.dispatched),
                kind="counter",
                help_text="Domain events delivered to the subscriber list.",
            ),
            Metric(
                name="events_dropped_total",
                value=float(snapshot.dropped),
                kind="counter",
                help_text=(
                    "Events discarded at a full dispatch queue. Always zero with inline "
                    "dispatch; non-zero means subscribers cannot keep up with the crawl."
                ),
            ),
            Metric(
                name="event_queue_depth",
                value=float(snapshot.queue_depth),
                kind="gauge",
                help_text="Events accepted and not yet delivered.",
            ),
            Metric(
                name="event_dispatch_seconds_total",
                value=snapshot.dispatch_seconds_total,
                kind="counter",
                help_text=(
                    "Wall-clock time spent delivering events to subscribers, summed. "
                    "Divide by events_dispatched_total for the mean."
                ),
            ),
            Metric(
                name="event_queue_wait_seconds_total",
                value=snapshot.queue_wait_seconds_total,
                kind="counter",
                help_text="Time events spent queued before delivery, summed. Zero inline.",
            ),
        ]
        for report in snapshot.subscribers:
            labels = {"subscriber": report.name}
            metrics.extend(
                [
                    Metric(
                        name="event_subscriber_handled_total",
                        value=float(report.handled),
                        kind="counter",
                        help_text="Events each subscriber processed without raising.",
                        labels=labels,
                    ),
                    Metric(
                        name="event_subscriber_failures_total",
                        value=float(report.failures),
                        kind="counter",
                        help_text=(
                            "Events each subscriber raised on. A count climbing in step "
                            "with the stream is a subscriber broken outright."
                        ),
                        labels=labels,
                    ),
                    Metric(
                        name="event_subscriber_seconds_total",
                        value=report.seconds_total,
                        kind="counter",
                        help_text="Wall-clock time spent inside each subscriber, summed.",
                        labels=labels,
                    ),
                ]
            )
        counter = self._root.metrics_subscriber_if_enabled()
        if counter is not None:
            # Event type names are a bounded label set — a few dozen classes,
            # changing only with a code change — so the label is safe where a
            # per-domain one would not be.
            for event_type, count in sorted(counter.counts().items()):
                metrics.append(
                    Metric(
                        name="events_observed_total",
                        value=float(count),
                        kind="counter",
                        help_text="Domain events observed, by event type.",
                        labels={"event": event_type},
                    )
                )
        return metrics

    async def _politeness_metrics(self) -> list[Metric]:
        """How many domains are being tracked, and how many are held back."""
        snapshot = self._root.politeness.snapshot()
        dispatches = sum(view.queued_dispatches for view in snapshot.domains)
        return [
            Metric(
                name="active_domains",
                value=float(snapshot.domain_count),
                kind="gauge",
                help_text="Domains with live politeness state on this node.",
            ),
            Metric(
                name="blocked_domains",
                value=float(len(snapshot.blocked_domains)),
                kind="gauge",
                help_text="Domains currently denied dispatch, for any reason.",
            ),
            Metric(
                name="retry_after_domains",
                value=float(len(snapshot.retry_after_domains)),
                kind="gauge",
                help_text="Domains held by an explicit Retry-After deadline.",
            ),
            Metric(
                name="crawl_delay_domains",
                value=float(len(snapshot.crawl_delay_domains)),
                kind="gauge",
                help_text="Domains paced by a Crawl-delay their host published.",
            ),
            # A counter, not a rate: the scraper differentiates it and picks
            # its own window. See this module's docstring.
            Metric(
                name="dispatches_total",
                value=float(dispatches),
                kind="counter",
                help_text="URLs this node has released for fetching since it started.",
            ),
        ]

    async def _rate_metrics(self) -> list[Metric]:
        """What the adaptive controller has learned, in aggregate."""
        policy = self._root.adaptive_rate_policy
        if policy is None:
            # Adaptation is switched off. Reporting zeros would look like a
            # controller that had learned nothing, which is a different and
            # much more alarming situation.
            return []
        snapshot = policy.snapshot()
        metrics = [
            Metric(
                name="adaptive_domains",
                value=float(snapshot.domain_count),
                kind="gauge",
                help_text="Domains the adaptive controller holds a learned rate for.",
            ),
            Metric(
                name="adaptive_domains_backing_off",
                value=float(len(snapshot.backing_off)),
                kind="gauge",
                help_text="Domains whose most recent response was a congestion signal.",
            ),
            Metric(
                name="adaptive_domains_at_minimum",
                value=float(len(snapshot.at_minimum)),
                kind="gauge",
                help_text=(
                    "Domains pinned at the configured rate floor. A non-zero value means the "
                    "crawler has backed off as far as it is allowed to."
                ),
            ),
        ]
        mean = snapshot.mean_rate
        if mean is not None:
            metrics.append(
                Metric(
                    name="adaptive_mean_rate",
                    value=mean,
                    kind="gauge",
                    help_text="Mean permitted request rate across tracked domains.",
                )
            )
            rates = [state.requests_per_second for state in snapshot.domains.values()]
            metrics.append(
                Metric(
                    name="adaptive_min_rate",
                    value=min(rates),
                    kind="gauge",
                    help_text="Lowest permitted request rate across tracked domains.",
                )
            )
            metrics.append(
                Metric(
                    name="adaptive_max_rate",
                    value=max(rates),
                    kind="gauge",
                    help_text="Highest permitted request rate across tracked domains.",
                )
            )
            metrics.append(
                Metric(
                    name="adaptive_rate_decreases_total",
                    value=float(sum(state.decreases for state in snapshot.domains.values())),
                    kind="counter",
                    help_text="Multiplicative decreases applied across all domains.",
                )
            )
            metrics.append(
                Metric(
                    name="adaptive_rate_increases_total",
                    value=float(sum(state.increases for state in snapshot.domains.values())),
                    kind="counter",
                    help_text="Additive increases applied across all domains.",
                )
            )
        return metrics

    async def _ring_metrics(self) -> list[Metric]:
        """How large this node believes the cluster to be."""
        members = self._root.ownership_service.members()
        ring = self._root.hash_ring
        return [
            Metric(
                name="ring_size",
                value=float(len(members)),
                kind="gauge",
                help_text="Nodes on this node's hash ring.",
            ),
            Metric(
                name="ring_virtual_nodes",
                value=float(len(ring.virtual_nodes())),
                kind="gauge",
                help_text="Total ring positions, across every member.",
            ),
        ]

    async def _cluster_metrics(self) -> list[Metric]:
        """What the last observation and recovery cycle concluded."""
        metrics: list[Metric] = []
        snapshot = self._root.membership_monitor.latest
        if snapshot is not None:
            metrics.append(
                Metric(
                    name="cluster_observed_nodes",
                    value=float(snapshot.cluster_size),
                    kind="gauge",
                    help_text="Nodes with an unexpired heartbeat at the last observation.",
                )
            )
            oldest = snapshot.oldest_heartbeat_age_seconds
            if oldest is not None:
                metrics.append(
                    Metric(
                        name="heartbeat_age_seconds",
                        value=oldest,
                        kind="gauge",
                        help_text=(
                            "Age of the least recent heartbeat observed. Bounds how stale the "
                            "cluster's picture of itself is."
                        ),
                    )
                )

        health = self._root.recovery_coordinator.health
        if health is not None:
            metrics.extend(
                [
                    Metric(
                        name="cluster_healthy_nodes",
                        value=float(health.healthy_count),
                        kind="gauge",
                        help_text="Nodes concluded healthy.",
                    ),
                    Metric(
                        name="cluster_suspected_nodes",
                        value=float(health.suspected_count),
                        kind="gauge",
                        help_text="Nodes absent from enough observations to be suspected.",
                    ),
                    Metric(
                        name="cluster_unavailable_nodes",
                        value=float(health.unavailable_count),
                        kind="gauge",
                        help_text="Nodes the cluster has stopped waiting for.",
                    ),
                    Metric(
                        name="cluster_membership_generation",
                        value=float(health.membership_generation),
                        kind="counter",
                        help_text="Distinct membership views this node has held.",
                    ),
                    Metric(
                        name="cluster_ring_generation",
                        value=float(health.ring_generation),
                        kind="counter",
                        help_text="Times this node has rebuilt its ring to a different membership.",
                    ),
                ]
            )
        return metrics

    async def _forwarding_metrics(self) -> list[Metric]:
        """How much work has crossed to and from peers.

        Read from the service only if it was ever built. Touching the
        property would construct a client and open a connection pool, which
        is not a thing a scrape may do.
        """
        service = self._root.forwarding_service_if_built()
        if service is None:
            return []
        return [
            Metric(
                name="forwarded_urls_total",
                value=float(service.sent_count),
                kind="counter",
                help_text="URLs handed to the node that owns them.",
            ),
            Metric(
                name="forwarded_duplicates_total",
                value=float(service.sent_duplicate_count),
                kind="counter",
                help_text="Forwarded URLs the destination reported it already held.",
            ),
            Metric(
                name="accepted_urls_total",
                value=float(service.accepted_count),
                kind="counter",
                help_text="URLs admitted from peer nodes.",
            ),
            Metric(
                name="accepted_duplicates_total",
                value=float(service.accepted_duplicate_count),
                kind="counter",
                help_text="Admitted envelopes that were redeliveries of work already held.",
            ),
        ]

    async def _bloom_metrics(self) -> list[Metric]:
        """How full the shared seen-URL filter is.

        The only source that crosses the network. A ``BITCOUNT`` over the
        whole array is O(m), so this is the one metric whose cost is worth
        knowing about — at the default sizing it reads 17 MiB of bits, which
        is fine at a scrape interval and would not be on the crawl path.
        """
        snapshot = await self._root.bloom_repository.snapshot()
        return [
            Metric(
                name="bloom_fill_ratio",
                value=snapshot.fill_ratio,
                kind="gauge",
                help_text="Fraction of the seen-URL filter's bits that are set.",
            ),
            Metric(
                name="bloom_estimated_urls",
                value=float(snapshot.estimated_insertions),
                kind="gauge",
                help_text="URLs the bit pattern implies have been recorded cluster-wide.",
            ),
            Metric(
                name="bloom_false_positive_rate",
                value=snapshot.estimated_false_positive_rate,
                kind="gauge",
                help_text=(
                    "Probability an unseen URL is currently reported as seen. Above the "
                    "configured target, the filter is discarding real URLs."
                ),
            ),
            Metric(
                name="bloom_capacity_urls",
                value=float(self._root.config.bloom_filter.expected_items),
                kind="gauge",
                help_text="URLs the filter was sized for.",
            ),
        ]

    def __repr__(self) -> str:
        return f"MetricsCollector(node_id={self._root.config.crawler.node_id!r})"


def render_prometheus(snapshot: MetricsSnapshot, *, node_id: str) -> str:
    """Return ``snapshot`` in Prometheus text exposition format.

    Kept apart from collection for the reason the ring visualizer is kept
    apart from the ring: the format is the part most likely to change, and a
    change to it must not be able to affect what is measured.

    Every series carries a ``node`` label, because a cluster's metrics are
    scraped into one place and a frontier depth with no node on it is a
    number nobody can act on.
    """
    lines: list[str] = []
    emitted: set[str] = set()
    for metric in snapshot.metrics:
        if metric.qualified_name not in emitted:
            lines.append(f"# HELP {metric.qualified_name} {metric.help_text}")
            lines.append(f"# TYPE {metric.qualified_name} {metric.kind}")
            emitted.add(metric.qualified_name)
        labels = {"node": node_id, **metric.labels}
        rendered = ",".join(f'{key}="{_escape(value)}"' for key, value in labels.items())
        lines.append(f"{metric.qualified_name}{{{rendered}}} {_number(metric.value)}")
    return "\n".join(lines) + "\n"


def render_text(snapshot: MetricsSnapshot) -> tuple[str, ...]:
    """Return one aligned ``name value`` line per metric, for a terminal."""
    width = max((len(metric.name) for metric in snapshot.metrics), default=0)
    lines = []
    for metric in snapshot.metrics:
        suffix = (
            ""
            if not metric.labels
            else " " + " ".join(f"{key}={value}" for key, value in metric.labels.items())
        )
        lines.append(f"{metric.name:<{width}}  {_number(metric.value)}{suffix}")
    return tuple(lines)


def _number(value: float) -> str:
    """Render a metric value without exponent noise on ordinary integers."""
    if value == int(value) and abs(value) < 1e15:
        return str(int(value))
    return repr(value)


def _escape(value: str) -> str:
    """Escape a label value for the exposition format."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def metric_names(metrics: Iterable[Metric]) -> Sequence[str]:
    """Return the qualified names of ``metrics``, for a test or a listing."""
    return [metric.qualified_name for metric in metrics]


def _describe(error: Exception) -> str:
    """Return a short description of why a metric source was unavailable."""
    if isinstance(error, CrawlerError):
        return error.message
    return str(error)
