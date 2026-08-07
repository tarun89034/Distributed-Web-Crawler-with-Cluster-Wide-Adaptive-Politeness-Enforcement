"""The :class:`CrawlerService` — one turn of the crawl, orchestrated.

Every component this service uses was built, tested, and wired before it
existed. What was missing was the thing that calls them in order, and that is
all this is: a sequence of delegations with the failure boundaries drawn
between them.

The service performs no crawl computation of its own. It does not normalise a
URL, decide whether one has been seen, resolve an owner, choose what to
dispatch, or work out how fast a domain may be crawled — those live in the
normaliser, the deduplication service, the ownership resolver, the scheduler,
and the rate policy respectively, and each is reachable from here through a
port. If a rule about crawling appears in this file, it is in the wrong file.

**Nothing here loops, sleeps, or waits.** :meth:`CrawlerService.crawl_once`
runs exactly one iteration and returns what happened. Repeating it is
:class:`~crawler.infrastructure.scheduling.CrawlLoop`'s job, in
infrastructure, for the same reason ``HeartbeatPublisher`` publishes once and
``HeartbeatScheduler`` owns the timer: business logic that sleeps can only be
tested by waiting.
"""

from collections.abc import Sequence
from datetime import datetime
from enum import Enum, auto
from typing import Any, final

from crawler.application.services.deduplication_service import DeduplicationService
from crawler.application.services.forwarding_service import ForwardingService
from crawler.application.services.routing_service import RoutingService
from crawler.application.services.scheduler_service import SchedulerService
from crawler.core.clock import Clock, system_clock
from crawler.core.config import CrawlerConfig
from crawler.core.domain import CrawlStatus, RobotsDirective
from crawler.core.events import (
    CanonicalHonoured,
    CanonicalRejected,
    DomainEvent,
    FetchCompleted,
    FetchFailed,
    LinksWithheld,
    ParseCompleted,
    RetryExhausted,
    RetryScheduled,
    RobotsDenied,
    URLDiscovered,
)
from crawler.core.exceptions import CrawlerError, FrontierFullError, NetworkError
from crawler.core.interfaces import (
    CanonicalPolicy,
    CrawlDelaySink,
    EventPublisher,
    Fetcher,
    Parser,
    RateFeedbackReporter,
    RetryBackoffSink,
    RetryPolicy,
    RobotsPolicy,
)
from crawler.core.logging import get_logger
from crawler.core.models import (
    REASON_EXHAUSTED,
    CanonicalVerdict,
    CrawlOutcome,
    FetchContext,
    FetchFailure,
    FetchResult,
    ParseResult,
    QueueEntry,
    RetryDecision,
    RobotsVerdict,
)
from crawler.core.value_objects import URL, DomainName

_logger = get_logger(__name__)


class _Placement(Enum):
    """Where one accepted URL ended up.

    Private to this module: it exists so the placement loop can count three
    outcomes without three booleans, and nothing outside needs to name it.
    The counts it produces reach the world as :class:`CrawlOutcome` fields.
    """

    #: Queued in this node's own frontier.
    LOCAL = auto()

    #: Handed to the peer that owns it.
    FORWARDED = auto()

    #: Discovered and not placed — a full frontier, an unreachable owner, a
    #: URL that could not be routed at all.
    DROPPED = auto()


@final
class CrawlerService:
    """Runs one crawl iteration: dispatch, fetch, parse, deduplicate, route.

    The pipeline stages in order, each delegated:

    =============================  ==================================
    :class:`SchedulerService`      what to crawl next, if anything
    :class:`RobotsPolicy`          whether it may be fetched at all
    :class:`Fetcher`               retrieve it
    :class:`RateFeedbackReporter`  what the response says about the site
    :class:`Parser`                extract links from it
    :class:`DeduplicationService`  which links are new
    :class:`RoutingService`        who owns each new link
    :class:`ForwardingService`     deliver the ones owned elsewhere
    =============================  ==================================

    **The robots check sits between dispatch and fetch, and nowhere else.**
    Three properties make that the only place it fits. It is *after*
    :meth:`SchedulerService.dispatch_next` has returned, so it cannot open a
    suspension point inside the scheduler's inspect-to-consume window, which
    has none and must keep having none. It is on the *one* path every URL
    takes — seeds, local discoveries, and work forwarded in by peers all
    converge on the frontier — so one check covers three admission routes.
    And it runs on the node that *owns* the domain, which is the node that
    would fetch it, so each node retrieves ``robots.txt`` only for hosts it is
    responsible for and the cache partitions itself along the ring without
    anything coordinating it.

    Checking at admission instead would need the check in three places, would
    put it on nodes that will never fetch the URL, and would decide against
    rules that may have expired by the time the URL reached the front of the
    queue.

    **A failure in one stage never reaches another.** Each stage is contained
    where it happens and produces an outcome the loop can carry on from. That
    is the property that lets a crawler survive the ordinary web: one
    unreachable host, one malformed document, or one full frontier must not
    stop a node that has thousands of other URLs to get on with.

    **A failed fetch may be requeued, and this service decides none of it.**
    Whether the failure is the kind that passes, how many attempts remain, and
    how long to wait are all :class:`RetryPolicy`'s answers; this service
    builds the :class:`FetchFailure`, asks, and acts on what comes back. There
    is no arithmetic here — no multiplier, no attempt comparison, no status
    code — which is what stops a second retry algorithm growing beside the
    first. The attempt count travels on the :class:`QueueEntry`, so it
    survives a restart without anything holding a table of URLs.

    Only a *fetch* is retried. A parse failure is not, because the response
    will parse identically next time; a routing failure is not, because the
    page was already crawled and only its discoveries were lost; and a robots
    denial is not, because nothing failed.

    **A canonical claim is placed like a link, and this service compares no
    hosts.** Whether ``<link rel="canonical">`` may be believed is
    :class:`CanonicalPolicy`'s answer; all this service does is ask, and then
    put an honoured claim through the same three calls every discovered link
    goes through — deduplicate, route, place. There is no path from a
    canonical claim to the frontier that does not pass through deduplication,
    which is what makes a claim harmless to the crawl's termination and what
    stops two pages naming each other from spinning. A guard over this file's
    AST fails the build if it ever reads ``.host``.
    """

    __slots__ = (
        "_canonical",
        "_clock",
        "_config",
        "_crawl_delay",
        "_deduplication",
        "_events",
        "_fetcher",
        "_forwarding",
        "_parser",
        "_rate_feedback",
        "_retry",
        "_retry_backoff",
        "_robots",
        "_routing",
        "_scheduler",
    )

    def __init__(
        self,
        scheduler: SchedulerService,
        fetcher: Fetcher,
        parser: Parser,
        deduplication: DeduplicationService,
        routing: RoutingService,
        config: CrawlerConfig,
        *,
        forwarding: ForwardingService | None = None,
        rate_feedback: RateFeedbackReporter | None = None,
        robots: RobotsPolicy | None = None,
        crawl_delay: CrawlDelaySink | None = None,
        canonical: CanonicalPolicy | None = None,
        retry: RetryPolicy | None = None,
        retry_backoff: RetryBackoffSink | None = None,
        events: EventPublisher | None = None,
        clock: Clock | None = None,
    ) -> None:
        """Initialise the service.

        Args:
            scheduler: Chooses what to crawl next. Asked, never second-guessed.
            fetcher: Retrieves a URL. A port, so no HTTP library is named here.
            parser: Extracts links from a response.
            deduplication: Decides which discovered URLs are new. The
                application-facing service rather than the ``BloomRepository``
                port beneath it: the port offers one atomic primitive, and the
                service is what turns a page's worth of links into verdicts.
            routing: Resolves ownership and queues or prepares each URL.
            config: Crawl behaviour. ``max_depth`` is the only field read.
            forwarding: Delivers envelopes to peers. ``None`` on a
                single-node deployment, where routing never produces one; an
                envelope arriving with no transport is counted as a dropped
                link rather than raised, because the node is configured
                exactly as its operator asked.
            rate_feedback: Told what each response implies about its site.
                Optional so the service can be exercised without a controller,
                and typed by its port so the application layer never names the
                infrastructure class that implements it.
            robots: Decides whether a dispatched URL may be fetched. ``None``
                switches enforcement off entirely, which is what
                ``CRAWLER_ROBOTS_ENABLED=false`` produces — deliberately an
                absent collaborator rather than a permissive one, so a node
                that is not enforcing has no robots machinery running at all
                rather than machinery that always says yes.
            crawl_delay: Receives the interval a host asks for between
                requests. Optional, and separate from ``robots`` because the
                two are different acts: one decides *whether*, the other
                records *how often*, and enforcing the second is the politeness
                controller's job rather than this service's or the policy's.
            canonical: Decides whether a page's ``<link rel="canonical">``
                claim may be believed. ``None`` — the
                ``CRAWLER_CANONICAL_ENABLED=false`` wiring — records the claim
                and acts on it nowhere, which is what shipped before this
                milestone. The absent-collaborator pattern once more, and it
                matters more here than elsewhere: a policy object that could
                be replaced with a permissive one would be a security boundary
                with a bypass, whereas an absent one simply removes the
                feature.
            retry: Decides whether a failed fetch is attempted again, and
                after how long. ``None`` — the ``CRAWLER_RETRY_ENABLED=false``
                wiring — is a node that reports a failure and requeues
                nothing, which is exactly the behaviour that shipped before
                this milestone. The absent-collaborator pattern again, rather
                than a policy that always says no.
            retry_backoff: Receives the wait a scheduled retry asks for.
                Separate from ``retry`` for the same reason ``crawl_delay`` is
                separate from ``robots``: deciding and enforcing are different
                acts, and the thing that enforces a wait is already the
                politeness controller. A retry policy with no sink still
                requeues; the domain simply is not held back first, which is
                a coherent configuration and not worth refusing.
            events: Where this service's domain events are published. ``None``
                — the ``CRAWLER_EVENTS_ENABLED=false`` wiring — means the
                events exist only as the log records they always were. Typed
                by the port, so this layer never learns whether delivery is
                inline or queued, or who is listening.
            clock: Source of dispatch timestamps. Injected, never read from
                the system clock, so a test drives a whole crawl on a
                synthetic timeline.
        """
        self._scheduler = scheduler
        self._fetcher = fetcher
        self._parser = parser
        self._deduplication = deduplication
        self._routing = routing
        self._config = config
        self._forwarding = forwarding
        self._rate_feedback = rate_feedback
        self._robots = robots
        self._crawl_delay = crawl_delay
        self._canonical = canonical
        self._retry = retry
        self._retry_backoff = retry_backoff
        self._events = events
        self._clock = clock if clock is not None else system_clock

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    async def crawl_once(self) -> CrawlOutcome:
        """Run one iteration and report what it did.

        Returns:
            :meth:`CrawlOutcome.idle` when nothing was dispatchable, and
            otherwise a record of the page processed. Never raises for an
            ordinary crawl failure — an unreachable host, an unparseable
            document, and a full frontier are all reported in the outcome,
            because they are the normal weather of crawling rather than
            conditions a caller could do anything about.
        """
        entry = await self._scheduler.dispatch_next()
        if entry is None:
            return CrawlOutcome.idle()

        denied = await self._robots_check(entry)
        if denied is not None:
            return denied

        started_at = self._clock()
        context = FetchContext.for_entry(entry, now=started_at, attempt_number=entry.attempt)
        # A `CrawlOutcome` here means no usable response was obtained and the
        # iteration is already over — whether nothing arrived or the server
        # answered with something the retry policy calls transient. Anything
        # else is the response to carry on with.
        response = await self._fetch(entry, context, started_at)
        if isinstance(response, CrawlOutcome):
            return response

        parsed = self._parse(response)
        if parsed is None:
            # Deliberately not retried. The bytes that would not parse are the
            # bytes that will arrive again, so another attempt costs a request
            # to reach the same conclusion.
            return CrawlOutcome(
                status=CrawlStatus.PARSE_FAILED,
                url=entry.url,
                status_code=response.status_code,
                fetch_duration_seconds=response.elapsed_seconds,
                failure_reason="the response body could not be parsed",
                attempt=entry.attempt,
            )

        return await self._place_discoveries(entry, response, parsed)

    async def seed(self, url: URL) -> bool:
        """Admit ``url`` as a starting point for the crawl.

        Seeds enter through :class:`RoutingService` exactly as a discovered
        link does — normalised, ownership-resolved, and queued locally or
        prepared for the node that owns it. There is deliberately no separate
        admission path: a seed that skipped routing would be crawled by
        whichever node happened to be started with it rather than by its
        owner, so every node given the same seed list would crawl the same
        pages and the cluster would do its work N times over.

        A seed is **recorded** in the seen-URL filter and **not filtered by
        it**, which are two decisions rather than one and both matter.

        Not filtered, because a seed is an operator instruction to start here.
        Dropping one because an earlier run had recorded it would make a
        restarted crawl do nothing at all — a state indistinguishable, from
        outside, from a crawler that failed to start.

        Recorded, because the seed is a page like any other and the rest of
        the site links back to it. Admitting it without recording it leaves
        the one URL in the crawl that nothing recognises, so the first page
        linking home queues it a second time and the seed is fetched twice.

        Recording is best-effort: a filter that cannot be reached costs the
        seed its protection from being rediscovered, and that is a far smaller
        problem than a node that will not start because a store is briefly
        unavailable.

        Args:
            url: The starting URL. Enters at depth 0, which is what makes
                ``max_depth`` mean "links from a seed".

        Returns:
            Whether the seed was placed. ``False`` when it belongs to a peer
            this node has no transport for.

        Raises:
            ValidationError: If the URL cannot be normalised. Seeds are
                operator input, so a malformed one is a configuration error
                and is raised rather than counted — unlike a discovered link,
                which comes from a document nobody vouched for.
            HashRingError: If no nodes are registered, so ownership cannot be
                resolved.
            FrontierFullError: If the URL is local and the frontier is full.
        """
        await self._record_seed(url)
        envelope = await self._routing.route(url, depth=0)
        if envelope is None:
            return True
        if self._forwarding is None:
            _logger.warning(
                "seed belongs to a peer and no forwarding transport is configured",
                extra={"url": url.value, "destination_node": envelope.destination_node.value},
            )
            return False
        await self._forwarding.forward(envelope)
        return True

    async def _robots_check(self, entry: QueueEntry) -> CrawlOutcome | None:
        """Ask whether ``entry`` may be fetched, and report its crawl delay.

        Returns the outcome that ends the iteration when the URL is forbidden,
        and ``None`` when the crawl may proceed — the same union-versus-flag
        shape :meth:`_fetch` uses, so the two decisions read alike in
        :meth:`crawl_once`.

        The delay is reported **before** the verdict is acted on, so a host
        that forbids this particular path still teaches the crawler the pace it
        wants for the paths it permits. Losing that because one URL happened to
        be disallowed would have the crawler ask again, faster, for the next
        one.

        A policy that raises is treated as permitting the fetch. That is the
        deliberate direction: the port is specified never to raise for an
        unreachable host — deciding what that means is its job, and
        ``on_unreachable`` is where the decision lives — so anything arriving
        here is a defect in the policy rather than a statement about the site,
        and stalling a crawl on it would let one bug in an advisory component
        stop the crawler entirely.
        """
        if self._robots is None:
            return None
        try:
            verdict = await self._robots.evaluate(entry.url)
        except CrawlerError as error:
            _logger.warning(
                "the robots policy failed; proceeding with the fetch",
                extra={
                    "url": entry.url.value,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return None

        self._report_crawl_delay(entry.domain, verdict)
        if verdict.allowed:
            return None
        # Announced from here rather than from inside the policy: the fact
        # worth carrying is not "the rules forbid this" but "this crawler
        # therefore did not fetch it", and obedience is this layer's act. The
        # policy counts the denial and constructs nothing, so there is exactly
        # one event per denial and the log record below shares its id.
        denied = RobotsDenied(
            url=verdict.url,
            reason=verdict.reason,
            status=verdict.status,
            matched_rule=verdict.matched_rule,
        )
        self._publish(denied)
        _logger.info(
            "robots.txt forbids this url",
            extra=_describe(
                denied,
                url=verdict.url.value,
                domain=entry.domain.value,
                reason=verdict.reason,
                rule=verdict.matched_rule,
                source=verdict.status.value,
            ),
        )
        return CrawlOutcome(
            status=CrawlStatus.ROBOTS_DENIED,
            url=entry.url,
            failure_reason=(
                f"robots.txt forbids this url ({verdict.reason}"
                + (f", {verdict.matched_rule}" if verdict.matched_rule is not None else "")
                + ")"
            ),
            attempt=entry.attempt,
        )

    def _report_crawl_delay(self, domain: DomainName, verdict: RobotsVerdict) -> None:
        """Tell politeness what interval ``domain``'s host asks for.

        Reported on every dispatch rather than only when it changes. The
        verdict is a statement of the host's current instruction, not a change
        notification, and having this service remember the last value it sent
        in order to skip a repeat would put a copy of politeness state in the
        orchestrator — where it could go stale, and where it does not belong.
        Registering is a dictionary write and idempotent by construction.
        """
        if self._crawl_delay is None:
            return
        self._crawl_delay.register_crawl_delay(domain, verdict.crawl_delay_seconds)

    async def _record_seed(self, url: URL) -> None:
        """Mark a seed as seen, ignoring both the verdict and any failure.

        The verdict is ignored on purpose — see :meth:`seed` — and so is a
        store that cannot answer, because refusing to start a crawl over the
        bookkeeping that stops one page being fetched twice would be the
        larger fault by far.
        """
        try:
            await self._deduplication.check_and_add(url)
        except CrawlerError as error:
            _logger.warning(
                "could not record a seed as seen; it may be crawled twice",
                extra={
                    "url": url.value,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )

    async def _fetch(
        self, entry: QueueEntry, context: FetchContext, started_at: datetime
    ) -> FetchResult | CrawlOutcome:
        """Retrieve one URL, reporting what the attempt implies about its site.

        Returns the result, or the outcome that ends the iteration when no
        usable response was obtained. A union rather than an exception because
        the containment is then visible in :meth:`crawl_once`: the failure is
        handled where it happens, and the caller reads as one straight
        sequence rather than as a body wrapped in handlers.

        The two ways a fetch fails are reported differently and then treated
        alike. An exception means nothing arrived, which is a ``FetchFailed``.
        A ``503`` means a response arrived and completed, which is a
        ``FetchCompleted`` carrying a status — publishing ``FetchFailed`` for
        it would say the transfer failed, and it did not. Both then go to the
        same retry decision, because the crawl is in the same position either
        way: no page, and a URL that may be worth asking for again.
        """
        try:
            result = await self._fetcher.fetch(context)
        except NetworkError as error:
            elapsed = self._elapsed_since(started_at)
            # The rate controller is told first. A host that times out is
            # evidence about that host's capacity whether or not this crawler
            # ever sees a body from it, and the observation is exactly as
            # useful as one carrying a 503.
            self._observe_failure(context, error, elapsed)
            failed = FetchFailed(
                url=context.url,
                reason=type(error).__name__,
                elapsed_seconds=elapsed,
            )
            self._publish(failed)
            _logger.warning(
                "fetch failed",
                extra=_describe(
                    failed,
                    url=context.url.value,
                    domain=context.domain.value,
                    error=type(error).__name__,
                    detail=error.message,
                ),
            )
            return await self._after_failed_fetch(
                entry,
                FetchFailure.from_error(
                    entry.url,
                    entry.domain,
                    attempt_number=entry.attempt,
                    error=error,
                    elapsed_seconds=elapsed,
                ),
                reason=f"{type(error).__name__}: {error.message}",
                elapsed_seconds=elapsed,
            )

        self._observe(context, result)
        completed = FetchCompleted(
            url=context.url,
            final_url=result.final_url,
            status_code=result.status_code,
            elapsed_seconds=result.elapsed_seconds,
            content_length=result.content_length,
            redirect_count=result.redirect_count,
        )
        self._publish(completed)
        _logger.info(
            "fetch completed",
            extra=_describe(
                completed,
                url=context.url.value,
                final_url=result.final_url.value,
                status_code=result.status_code,
                elapsed_ms=round(result.elapsed_seconds * 1000, 2),
                bytes=result.content_length,
            ),
        )
        if self._retry is not None and self._retry.is_transient_status(result.status_code):
            return await self._after_failed_fetch(
                entry,
                FetchFailure.from_status(
                    entry.url,
                    entry.domain,
                    attempt_number=entry.attempt,
                    status_code=result.status_code,
                    elapsed_seconds=result.elapsed_seconds,
                ),
                reason=f"the server answered {result.status_code}",
                elapsed_seconds=result.elapsed_seconds,
            )
        return result

    async def _after_failed_fetch(
        self,
        entry: QueueEntry,
        failure: FetchFailure,
        *,
        reason: str,
        elapsed_seconds: float,
    ) -> CrawlOutcome:
        """Ask whether ``failure`` should be retried, act on it, and report.

        The one place a fetch failure turns into a decision, whichever of the
        two shapes it arrived in. Everything about *what* to do comes back
        from the policy; everything this method does is carry it out.

        A node with no retry policy takes the first branch and produces
        precisely the outcome it produced before this milestone — a reported
        failure and nothing requeued.
        """
        if self._retry is None:
            return self._failure_outcome(entry, failure, reason=reason, elapsed=elapsed_seconds)

        decision = self._retry.decide(failure)
        if not decision.should_retry:
            if decision.reason == REASON_EXHAUSTED:
                self._announce_exhausted(failure)
            return self._failure_outcome(
                entry,
                failure,
                reason=reason,
                elapsed=elapsed_seconds,
                exhausted=decision.reason == REASON_EXHAUSTED,
            )

        if not await self._requeue(entry, failure, decision):
            return self._failure_outcome(
                entry,
                failure,
                reason=f"{reason}; the retry could not be queued",
                elapsed=elapsed_seconds,
            )
        return self._failure_outcome(
            entry,
            failure,
            reason=f"{reason}; attempt {decision.next_attempt_number} scheduled",
            elapsed=elapsed_seconds,
            scheduled=decision.delay_seconds,
        )

    async def _requeue(
        self, entry: QueueEntry, failure: FetchFailure, decision: RetryDecision
    ) -> bool:
        """Hold the domain back and put ``entry`` back on the queue.

        Returns whether the entry was queued.

        **The backoff is registered before the entry is submitted**, and the
        order matters under concurrency. A worker running beside this one
        could otherwise peek the requeued entry and dispatch it in the window
        between the two calls, which would retry a URL that had just failed
        with no wait at all — the one outcome backing off exists to prevent.
        The cost of this order is that a submission which then fails leaves a
        domain briefly held for a retry that never happened, which is a few
        seconds of extra politeness towards a host that has just failed.

        A frontier that is full is contained here rather than raised. The page
        this iteration was working on is already lost; taking the crawl down
        over the retry would turn a bounded failure into an unbounded one.
        """
        if self._retry_backoff is not None:
            self._retry_backoff.register_retry_backoff(entry.domain, decision.delay_seconds)
        try:
            await self._scheduler.submit(entry.for_retry())
        except FrontierFullError:
            _logger.warning(
                "frontier full; the retry was not queued",
                extra={
                    "url": entry.url.value,
                    "attempt": failure.attempt_number,
                    "failure": failure.description,
                },
            )
            return False
        except CrawlerError as error:
            _logger.warning(
                "could not queue the retry",
                extra={
                    "url": entry.url.value,
                    "attempt": failure.attempt_number,
                    "failure": failure.description,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return False

        # Published *after* the submission, so the event says the retry was
        # queued rather than that one was intended. It therefore follows the
        # `URLQueued` the scheduler publishes, which is the honest order: the
        # URL was queued, and that queueing was a retry.
        event = RetryScheduled(
            url=failure.url,
            domain=failure.domain,
            attempt_number=failure.attempt_number,
            next_attempt_number=decision.next_attempt_number,
            delay_seconds=decision.delay_seconds,
            failure=failure.description,
            status_code=failure.status_code,
        )
        self._publish(event)
        _logger.info(
            "retry scheduled",
            extra=_describe(
                event,
                url=failure.url.value,
                domain=failure.domain.value,
                attempt=failure.attempt_number,
                next_attempt=decision.next_attempt_number,
                delay_seconds=round(decision.delay_seconds, 3),
                failure=failure.description,
            ),
        )
        return True

    def _announce_exhausted(self, failure: FetchFailure) -> None:
        """Record that a URL has used its last permitted attempt.

        At WARNING rather than INFO: a URL the crawler tried repeatedly and
        gave up on is a page it will not fetch, and an operator watching a
        host degrade should see it without turning a level up.
        """
        event = RetryExhausted(
            url=failure.url,
            domain=failure.domain,
            attempts=failure.attempt_number,
            failure=failure.description,
            status_code=failure.status_code,
        )
        self._publish(event)
        _logger.warning(
            "retries exhausted; the url was given up",
            extra=_describe(
                event,
                url=failure.url.value,
                domain=failure.domain.value,
                attempts=failure.attempt_number,
                failure=failure.description,
            ),
        )

    def _failure_outcome(
        self,
        entry: QueueEntry,
        failure: FetchFailure,
        *,
        reason: str,
        elapsed: float,
        scheduled: float | None = None,
        exhausted: bool = False,
    ) -> CrawlOutcome:
        """Return the outcome of an iteration whose fetch produced no page."""
        return CrawlOutcome(
            status=CrawlStatus.FETCH_FAILED,
            url=entry.url,
            status_code=failure.status_code,
            fetch_duration_seconds=elapsed,
            failure_reason=reason,
            attempt=entry.attempt,
            retry_scheduled=scheduled is not None,
            retry_exhausted=exhausted,
            retry_delay_seconds=scheduled if scheduled is not None else 0.0,
        )

    def _parse(self, result: FetchResult) -> ParseResult | None:
        """Extract links from a response, or ``None`` if it could not be read.

        A parse failure is contained here and deliberately **not** reported to
        the rate controller. The server served the request perfectly well;
        that the crawler could not read what came back says nothing about how
        fast the site may be crawled, and feeding it in as congestion would
        have a crawler throttle a healthy site over its own bug.
        """
        try:
            parsed = self._parser.parse(result)
        except CrawlerError as error:
            _logger.warning(
                "parse failed",
                extra={
                    "url": result.final_url.value,
                    "status_code": result.status_code,
                    "content_length": result.content_length,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return None

        event = ParseCompleted(
            url=parsed.source_url,
            number_of_links=parsed.link_count,
            parse_duration_seconds=parsed.parse_duration_seconds,
            encoding=parsed.encoding,
        )
        self._publish(event)
        _logger.debug(
            "parse completed",
            extra=_describe(
                event,
                url=parsed.source_url.value,
                discovered=parsed.link_count,
                encoding=parsed.encoding,
            ),
        )
        return parsed

    async def _place_discoveries(
        self, entry: QueueEntry, result: FetchResult, parsed: ParseResult
    ) -> CrawlOutcome:
        """Deduplicate this page's links and route whatever is new.

        The depth limit and the page's ``nofollow`` directive are both applied
        **before** deduplication, which is the one ordering decision here worth
        stating outright. Recording a URL as seen and then discarding it would
        bar it permanently: the same page discovered later by a shorter path,
        or from a page that does not say ``nofollow`` — both the normal case,
        since the web is neither a tree nor uniformly annotated — would come
        back "already seen" and never be crawled. Filtering first costs one
        comparison per page and keeps the filter a record of what the crawler
        actually took on.

        This is where ``nofollow`` is obeyed, and it is worth being clear about
        why here rather than in the parser. The parser reported that the page
        carries the directive; that is a fact about the document. Withholding
        the links is a decision about the crawl, and the crawl is what this
        layer orchestrates. Putting the same three lines in
        ``BeautifulSoupParser`` would make a document reader start deciding
        what gets crawled.

        The page's canonical claim is evaluated here too, and **``nofollow``
        withholds it along with the links**. A canonical is an identity claim
        rather than a link the page invites the crawler to follow, so an
        argument exists for treating the two differently — but a page that has
        asked for none of its outbound references to be taken up, and is then
        taken up on one of them, has had a directive leak. Leak-free is worth
        more than the distinction.
        """
        depth = entry.depth + 1
        follow = RobotsDirective.NOFOLLOW not in parsed.meta_robots
        noindex = RobotsDirective.NOINDEX in parsed.meta_robots
        candidates = self._within_depth(parsed.discovered_urls, depth) if follow else ()
        beyond_depth = parsed.link_count - len(candidates)
        if not follow and parsed.link_count:
            self._announce_withheld(parsed)

        verdict = self._evaluate_canonical(parsed) if follow else None

        try:
            accepted = await self._deduplication.filter_new(candidates)
        except CrawlerError as error:
            # The page itself was crawled successfully. Only its discoveries
            # were lost, so this is a routing failure rather than a failed
            # crawl — reporting it as the latter would make a Redis blip look
            # like a site that had stopped responding.
            _logger.warning(
                "deduplication unavailable; this page's links were not placed",
                extra={
                    "url": entry.url.value,
                    "discovered": parsed.link_count,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return CrawlOutcome(
                status=CrawlStatus.ROUTING_FAILED,
                url=entry.url,
                status_code=result.status_code,
                fetch_duration_seconds=result.elapsed_seconds,
                discovered_links=parsed.link_count,
                # Every link is dropped, not merely the ones that were still
                # in contention: the depth-limited ones were discarded before
                # the filter was asked, and both are discoveries this page
                # produced and this node did not place.
                dropped_links=parsed.link_count,
                nofollow=not follow,
                noindex=noindex,
                canonical_url=verdict.declared_url if verdict is not None else None,
                canonical_outcome=verdict.outcome if verdict is not None else None,
                failure_reason=f"{type(error).__name__}: {error.message}",
                attempt=entry.attempt,
            )

        # The canonical is placed before the links, and separately from them.
        # Before, because a page's statement about its own address is the more
        # useful discovery of the two. Separately, because folding it into
        # `accepted` would let `accepted_links` exceed `discovered_links` and
        # break the narrowing the counters promise: the parser found the links,
        # and it did not find this.
        canonical_placed = await self._place_canonical(verdict, entry, depth=depth)

        # Links past the depth limit were discovered and deliberately not
        # placed, which is what `dropped_links` counts, so they start the
        # tally rather than being reported separately.
        routed = forwarded = 0
        unplaced = 0
        for url in accepted:
            match await self._place(url, depth=depth, parent=entry.url):
                case _Placement.LOCAL:
                    routed += 1
                case _Placement.FORWARDED:
                    forwarded += 1
                case _Placement.DROPPED:
                    unplaced += 1

        return CrawlOutcome(
            status=CrawlStatus.ROUTING_FAILED if unplaced else CrawlStatus.COMPLETED,
            url=entry.url,
            status_code=result.status_code,
            fetch_duration_seconds=result.elapsed_seconds,
            discovered_links=parsed.link_count,
            accepted_links=len(accepted),
            routed_links=routed,
            forwarded_links=forwarded,
            dropped_links=beyond_depth + unplaced,
            nofollow=not follow,
            noindex=noindex,
            canonical_url=verdict.declared_url if verdict is not None else None,
            canonical_outcome=verdict.outcome if verdict is not None else None,
            canonical_placed=canonical_placed,
            failure_reason=(
                f"{unplaced} of {len(accepted)} new link(s) could not be placed"
                if unplaced
                else None
            ),
            attempt=entry.attempt,
        )

    def _evaluate_canonical(self, parsed: ParseResult) -> CanonicalVerdict | None:
        """Ask what this page's canonical claim may do, and record the answer.

        ``None`` when there is no policy or the page declared no canonical —
        the two are different facts about the node and the page, and neither
        produces anything to place, so the caller treats them alike.

        A self-referential claim is answered and then passes in silence. It is
        what most pages that carry the tag declare, and an event per page
        saying so would cost the stream its signal.

        **A claim the policy cannot judge is discarded, not raised.** The
        declared URL is page content, and page content is the one input to
        this service that an attacker writes. A malformed one must cost the
        claim and nothing else: the page was fetched successfully and its
        links are about to be placed, and letting a stray tag end the
        iteration would hand any site a way to stop a page being crawled by
        publishing something unparseable.

        The shipped parser normalises what it extracts and drops what will not
        normalise, so this is unreachable through it. ``Parser`` is a port,
        the contract does not require that, and a boundary that holds only
        because of the implementation behind it is not a boundary.
        """
        if self._canonical is None or parsed.canonical_url is None:
            return None

        try:
            verdict = self._canonical.evaluate(
                source_url=parsed.source_url, declared_url=parsed.canonical_url
            )
        except CrawlerError as error:
            _logger.warning(
                "canonical claim could not be evaluated; ignoring it",
                extra={
                    "url": parsed.source_url.value,
                    "declared_url": parsed.canonical_url.value,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return None

        if verdict.honoured:
            self._announce_canonical_honoured(verdict)
        elif verdict.rejected:
            self._announce_canonical_rejected(verdict)
        return verdict

    async def _place_canonical(
        self, verdict: CanonicalVerdict | None, entry: QueueEntry, *, depth: int
    ) -> bool:
        """Place an honoured canonical as an ordinary discovery. Report whether it landed.

        The URL goes through deduplication and routing exactly as a link does,
        and for the same reason it must: a canonical that skipped the filter
        would let two pages naming each other be placed forever, and one that
        skipped routing would put work on a node that does not own it. Because
        the claim is same-host by the time it arrives here, ownership resolves
        to whoever owns the page that made it — so this never forwards, and
        that is a consequence of the rule rather than an assumption made here.

        A canonical already seen is not an error and not a placement: the
        crawler had it, which is the outcome the claim was hoping for.

        **The depth limit applies, through the same call the links use.** Not
        a similar check — :meth:`_within_depth`, the one function that knows
        what ``max_depth`` means, so the two can never drift into disagreeing.
        Without it a canonical is a hole in the bound: each claim is placed at
        ``depth + 1`` unchecked, the page it names is fetched, and *its* claim
        is placed unchecked in turn, so a chain of pages naming one another
        walks past any configured depth for as long as the URLs are distinct.
        An operator who set ``CRAWLER_MAX_DEPTH`` to bound a crawl would not
        get a bounded crawl, and the site deciding how far to walk would be
        the site being crawled.
        """
        url = verdict.canonical_url if verdict is not None else None
        if url is None:
            return False
        if not self._within_depth((url,), depth):
            _logger.debug(
                "canonical url is past the depth limit; not placed",
                extra={"url": entry.url.value, "canonical_url": url.value, "depth": depth},
            )
            return False

        try:
            accepted = await self._deduplication.filter_new((url,))
        except CrawlerError as error:
            # Contained rather than raised, and deliberately not promoted to a
            # ROUTING_FAILED outcome: the page's own links were placed a
            # moment ago through the same service, so a failure here is a
            # blip that cost one URL rather than evidence about the page.
            _logger.warning(
                "deduplication unavailable; canonical url was not placed",
                extra={
                    "url": entry.url.value,
                    "canonical_url": url.value,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return False

        if not accepted:
            return False
        return await self._place(accepted[0], depth=depth, parent=entry.url) is _Placement.LOCAL

    def _announce_canonical_honoured(self, verdict: CanonicalVerdict) -> None:
        """Record that a page's claim about its own address was believed."""
        event = CanonicalHonoured(source_url=verdict.source_url, canonical_url=verdict.declared_url)
        self._publish(event)
        _logger.debug(
            "canonical claim honoured",
            extra=_describe(
                event,
                url=verdict.source_url.value,
                canonical_url=verdict.declared_url.value,
                reason=verdict.reason,
            ),
        )

    def _announce_canonical_rejected(self, verdict: CanonicalVerdict) -> None:
        """Record that a page claimed a URL on a host it does not serve.

        Logged at INFO rather than DEBUG. This is the security boundary doing
        its job, and an operator who has never seen one of these has no way to
        know the boundary is there.
        """
        event = CanonicalRejected(
            source_url=verdict.source_url,
            declared_url=verdict.declared_url,
            reason=verdict.reason,
        )
        self._publish(event)
        _logger.info(
            "canonical claim rejected",
            extra=_describe(
                event,
                url=verdict.source_url.value,
                declared_url=verdict.declared_url.value,
                reason=verdict.reason,
            ),
        )

    def _announce_withheld(self, parsed: ParseResult) -> None:
        """Record that a page's links were not placed, on its own instruction."""
        event = LinksWithheld(url=parsed.source_url, withheld=parsed.link_count)
        self._publish(event)
        _logger.info(
            "page declares nofollow; its links were not placed",
            extra=_describe(
                event,
                url=parsed.source_url.value,
                withheld=parsed.link_count,
            ),
        )

    async def _place(self, url: URL, *, depth: int, parent: URL) -> _Placement:
        """Route one accepted URL, containing whatever placing it raises.

        The boundary is drawn around a **single** placement rather than around
        the loop. One link pointing at a domain whose owner has no configured
        address must not cost the crawler the other forty-nine links on the
        same page.
        """
        discovered = URLDiscovered(url=url, depth=depth, parent=parent)
        self._publish(discovered)
        _logger.debug(
            "url discovered",
            extra=_describe(
                discovered,
                url=url.value,
                depth=depth,
                parent=parent.value,
            ),
        )
        try:
            envelope = await self._routing.route(url, depth=depth, parent=parent)
        except FrontierFullError:
            # Backpressure, not a fault: this node is already holding as much
            # work as it agreed to. The URL has been recorded as seen, so it
            # will not come back — the documented cost of a *bounded* frontier,
            # which durability does not change: `DurableFrontier` delegates
            # capacity to the `LocalFrontier` it holds, so a full frontier
            # drops either way. Raising the bound is the only thing that helps.
            _logger.warning(
                "frontier full; discovered url dropped",
                extra={"url": url.value, "depth": depth, "parent": parent.value},
            )
            return _Placement.DROPPED
        except CrawlerError as error:
            _logger.warning(
                "could not route discovered url",
                extra={
                    "url": url.value,
                    "depth": depth,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return _Placement.DROPPED

        if envelope is None:
            return _Placement.LOCAL

        if self._forwarding is None:
            _logger.warning(
                "discovered url belongs to a peer and no forwarding transport is configured",
                extra={"url": url.value, "destination_node": envelope.destination_node.value},
            )
            return _Placement.DROPPED

        try:
            await self._forwarding.forward(envelope)
        except CrawlerError as error:
            _logger.warning(
                "could not forward discovered url",
                extra={
                    "url": url.value,
                    "destination_node": envelope.destination_node.value,
                    "error": type(error).__name__,
                    "detail": error.message,
                },
            )
            return _Placement.DROPPED
        return _Placement.FORWARDED

    def _within_depth(self, urls: Sequence[URL], depth: int) -> Sequence[URL]:
        """Return ``urls`` if ``depth`` is inside the configured limit, else none.

        All or nothing, because every link on one page is discovered at the
        same depth. The comparison is therefore made once per page rather than
        once per link.
        """
        if depth > self._config.max_depth:
            return ()
        return urls

    def _observe(self, context: FetchContext, result: FetchResult) -> None:
        """Report what a completed response implies about its site."""
        if self._rate_feedback is None:
            return
        self._rate_feedback.process(context.domain, result)

    def _observe_failure(self, context: FetchContext, error: NetworkError, elapsed: float) -> None:
        """Report what a failed fetch implies about its site."""
        if self._rate_feedback is None:
            return
        self._rate_feedback.process_failure(
            context.domain,
            error,
            latency_seconds=elapsed,
            observed_at=self._clock(),
        )

    def _elapsed_since(self, started_at: datetime) -> float:
        """Return how long has passed since ``started_at``, by the injected clock.

        Used only for a fetch that produced no result and therefore reported
        no duration of its own. A successful fetch's ``elapsed_seconds`` is
        measured by the fetcher, which is closer to the socket than this is.
        """
        return max(0.0, (self._clock() - started_at).total_seconds())

    def __repr__(self) -> str:
        return (
            f"CrawlerService(max_depth={self._config.max_depth}, "
            f"forwarding={self._forwarding is not None}, "
            f"robots={self._robots is not None}, "
            f"retry={self._retry is not None})"
        )


def _describe(event: DomainEvent, **fields: Any) -> dict[str, Any]:
    """Return log ``extra`` naming ``event`` and carrying ``fields``.

    The same two keys every service in this layer attaches — the event's type
    and its id — written once here rather than restated at each call site.
    The log record and the published event carry the same ``event_id``, which
    is what lets a consumer of the stream find the richer log line for any
    event it observed.
    """
    return {"event": type(event).__name__, "event_id": str(event.event_id), **fields}
