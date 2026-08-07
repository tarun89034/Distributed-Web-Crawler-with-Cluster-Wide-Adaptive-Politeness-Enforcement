"""What one turn of the crawl loop did.

A Report in the sense chapter 6 uses the word: generated output describing a
decision already taken, not state anything reads back. Nothing in the crawl
path consults a :class:`CrawlOutcome` — the frontier, the filter, and the
rate controller each hold their own state — which is what makes it safe to
log, count, and expose without any risk of it becoming a second authority on
work that has already happened.

It is deliberately a *value*, not a status code. A crawl iteration can end in
six distinguishable ways and a caller that has to infer which from a bare
``bool`` ends up re-deriving the reason from whatever fields happen to be
populated. Naming the outcomes puts that decision in one place.
"""

from dataclasses import dataclass

from crawler.core.domain import CanonicalOutcome, CrawlStatus
from crawler.core.value_objects import URL


@dataclass(frozen=True, slots=True, kw_only=True)
class CrawlOutcome:
    """The result of one crawl iteration.

    Immutable, and composed only of value objects and primitives: no fetch
    result, no parse result, no envelope. Those carry response bodies, header
    mappings, and transport identities, and a record meant to be logged once
    per page must not hold a document alive or leak a networking type into
    the reporting surface.

    The link counts narrow at each stage — ``discovered`` ≥ ``accepted`` ≥
    ``routed`` + ``forwarded`` — and keeping all four is what makes the
    difference between "this page had no new links" and "this page had a
    hundred, all of them already seen" visible without a second query.

    Attributes:
        status: How the iteration ended.
        url: The URL this iteration processed, or ``None`` when idle.
        status_code: HTTP status, when a response arrived.
        fetch_duration_seconds: Wall-clock time the fetch took. Present even
            on a failure, where it is the time spent before giving up.
        discovered_links: Links the parser found, repeats included.
        accepted_links: Of those, the ones deduplication reported as new.
        routed_links: Accepted links that belong to this node and were queued
            locally.
        forwarded_links: Accepted links owned by a peer and handed to it.
        dropped_links: Accepted links that could not be placed — a full
            frontier, a depth limit, a ``nofollow`` page, an unroutable
            destination. Counted rather than silently absorbed, because a
            crawler quietly discarding discoveries looks identical to one that
            found nothing.
        nofollow: Whether the page asked that its links not be followed, and
            they were therefore not placed. A *record of obedience*, and the
            reason ``dropped_links`` can equal ``discovered_links`` on a page
            where nothing went wrong at all.
        noindex: Whether the page asked not to be indexed. Recorded and acted
            on nowhere, because this crawler maintains no index — the
            directive is reported so an operator can see it was received, and
            honouring it requires nothing further.
        canonical_url: The URL the page declared as its canonical form, if it
            declared one. Recorded **whatever was decided about it**, so a
            rejected claim leaves evidence: an operator looking into a host
            that keeps naming URLs it does not serve needs to see what it
            named, and a counter alone cannot say.
        canonical_outcome: What was decided about that claim — honoured,
            rejected, or self-referential — or ``None`` when the page declared
            no canonical or this node is not acting on them. Carried
            separately from ``canonical_placed`` because "believed" and
            "queued something" are different facts: an honoured claim naming a
            URL the crawler already has is believed and queues nothing.
        canonical_placed: Whether that claim was honoured *and* produced a URL
            this node queued.
        failure_reason: What went wrong, in a sentence, when something did.
            Also carries the explanation of a ``ROBOTS_DENIED`` outcome, where
            nothing went wrong and there is still something to say.
        attempt: Which fetch attempt this iteration was, 1-based. Anything
            above ``1`` means the URL had already failed at least once, which
            is what separates "this crawler is retrying and recovering" from
            "this crawler is retrying and getting nowhere".
        retry_scheduled: Whether the failure was requeued for another attempt.
        retry_exhausted: Whether the failure was the last attempt permitted,
            so the URL was given up. Distinct from simply *not* scheduling a
            retry: a ``404`` schedules none either, and an operator watching
            for a host the crawler has abandoned needs the two apart.
        retry_delay_seconds: How long the domain was held before the next
            attempt. ``0.0`` unless ``retry_scheduled``.
    """

    status: CrawlStatus
    url: URL | None = None
    status_code: int | None = None
    fetch_duration_seconds: float = 0.0
    discovered_links: int = 0
    accepted_links: int = 0
    routed_links: int = 0
    forwarded_links: int = 0
    dropped_links: int = 0
    nofollow: bool = False
    noindex: bool = False
    canonical_url: URL | None = None
    canonical_outcome: CanonicalOutcome | None = None
    canonical_placed: bool = False
    failure_reason: str | None = None
    attempt: int = 1
    retry_scheduled: bool = False
    retry_exhausted: bool = False
    retry_delay_seconds: float = 0.0

    @classmethod
    def idle(cls) -> "CrawlOutcome":
        """Return the outcome of an iteration that had no work to do.

        A constructor rather than a module constant, so a caller can never
        hold a reference that compares equal to some other iteration's result
        by accident.
        """
        return cls(status=CrawlStatus.IDLE)

    @property
    def is_idle(self) -> bool:
        """Whether there was nothing to dispatch."""
        return self.status is CrawlStatus.IDLE

    @property
    def fetched(self) -> bool:
        """Whether a response was obtained.

        True for a ``404`` as much as a ``200``: the transfer completed, which
        is the question this answers. Whether the *server* was happy is
        :attr:`status_code`.
        """
        return self.status_code is not None

    @property
    def failed(self) -> bool:
        """Whether this iteration ended in a failure of any stage.

        ``ROBOTS_DENIED`` is deliberately absent. A URL the crawler was
        forbidden to request is the protocol working, and counting it as a
        failure would have a well-behaved crawler on a restrictive site raise
        exactly the alarm a broken one does.
        """
        return self.status in {
            CrawlStatus.FETCH_FAILED,
            CrawlStatus.PARSE_FAILED,
            CrawlStatus.ROUTING_FAILED,
        }

    @property
    def robots_denied(self) -> bool:
        """Whether ``robots.txt`` forbade this URL, so it was never requested."""
        return self.status is CrawlStatus.ROBOTS_DENIED

    @property
    def is_retry(self) -> bool:
        """Whether this iteration was a repeat attempt at a URL."""
        return self.attempt > 1

    @property
    def placed_links(self) -> int:
        """Accepted links that reached a frontier, local or remote."""
        return self.routed_links + self.forwarded_links

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        if self.is_idle:
            return "idle: nothing dispatchable"
        target = self.url.value if self.url is not None else "unknown"
        if self.failure_reason is not None:
            return f"{self.status.value}: {target} — {self.failure_reason}"
        return (
            f"{self.status.value}: {target} — "
            f"{self.discovered_links} link(s) found, "
            f"{self.accepted_links} new, "
            f"{self.routed_links} queued, "
            f"{self.forwarded_links} forwarded"
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class CrawlProgress:
    """What a crawl loop has done since it started.

    A snapshot in chapter 6's sense: an immutable view of a subsystem's state
    at one instant, replaced by a newer one rather than mutated. Every figure
    is **cumulative and monotonic**, which is what makes it safe to expose as
    a counter — a scraper differentiates it and picks its own window, and a
    node restarting resets to zero, which the scraper can see.

    Idle iterations are counted separately from completed ones and not folded
    into either. A node reporting a hundred thousand iterations and eleven
    pages is not broken; it has caught up with its frontier and is polling.
    Merging the two would make an idle crawler indistinguishable from a busy
    one at a glance, which is the one distinction this snapshot exists for.

    Attributes:
        iterations: Turns of the loop, idle ones included.
        idle_iterations: Turns that found nothing dispatchable.
        pages_fetched: Responses obtained, whatever their status.
        pages_failed: Iterations that ended in a failure of any stage.
        links_discovered: Links seen in parsed documents, repeats included.
        links_accepted: Of those, the ones deduplication reported as new.
        links_routed: Accepted links queued on this node.
        links_forwarded: Accepted links handed to the node that owns them.
        links_dropped: Accepted links that reached no frontier at all.
        pages_robots_denied: URLs dispatched and then not requested, because
            ``robots.txt`` forbids them. Counted apart from both fetches and
            failures: nothing was retrieved and nothing went wrong.
        pages_nofollow: Pages that asked their links not be followed.
        pages_noindex: Pages that asked not to be indexed. Recorded so the
            directive is visible; this crawler has no index, so nothing else
            follows from it.
        canonical_honoured: Canonical claims believed — a page naming another
            URL on its own host.
        canonical_placed: Of those, the ones that queued a URL. Lower than
            ``canonical_honoured`` whenever the named URL had been seen
            already, which is the ordinary case on a site the crawler has
            worked through.
        canonical_rejected: Claims refused for naming a host the page does not
            serve. **The security boundary, counted.** A host driving this
            upward is either misconfigured or attempting to bar URLs it does
            not own from the crawl.

            There is deliberately no separate cross-host counter beside this
            one. Naming a foreign host is the *only* ground on which a claim
            is refused, so a second counter would be a second name for this
            number — and two names for one number is how a metric and its
            documentation come to disagree. If another ground is ever added,
            the reason belongs on the verdict and the split belongs here, in
            that order.
        canonical_self: Claims naming the page itself, which ask for nothing
            and get it. Counted so the other three can be read against the
            volume of pages that carry the tag at all — most of them.
        fetch_seconds: Total wall-clock time spent fetching.
        retries_scheduled: Failed attempts that were requeued.
        retries_exhausted: URLs given up after their last permitted attempt.
        retry_attempts: Iterations that were themselves repeat attempts.
        retry_successes: Repeat attempts that went on to complete.
        retry_failures: Repeat attempts that failed again.
        retry_delay_seconds: Total backoff scheduled across every retry, for
            reading a mean against ``retries_scheduled``.
        in_flight: Iterations executing right now. The one gauge here, and
            the only figure that can go down.
    """

    iterations: int = 0
    idle_iterations: int = 0
    pages_fetched: int = 0
    pages_failed: int = 0
    links_discovered: int = 0
    links_accepted: int = 0
    links_routed: int = 0
    links_forwarded: int = 0
    links_dropped: int = 0
    pages_robots_denied: int = 0
    pages_nofollow: int = 0
    pages_noindex: int = 0
    canonical_honoured: int = 0
    canonical_placed: int = 0
    canonical_rejected: int = 0
    canonical_self: int = 0
    fetch_seconds: float = 0.0
    retries_scheduled: int = 0
    retries_exhausted: int = 0
    retry_attempts: int = 0
    retry_successes: int = 0
    retry_failures: int = 0
    retry_delay_seconds: float = 0.0
    in_flight: int = 0

    @property
    def working_iterations(self) -> int:
        """Turns that had work to do."""
        return self.iterations - self.idle_iterations

    @property
    def retries_pending(self) -> int:
        """Retries scheduled that have not yet come back round to be attempted.

        Derived rather than counted, because the two figures it subtracts are
        the only two anything observes: a retry is scheduled here and consumed
        here, and a queue depth maintained separately could disagree with both.
        Clamped at zero — a retry scheduled before a restart is attempted after
        it, and the attempt is counted by a process that never saw the
        scheduling.
        """
        return max(0, self.retries_scheduled - self.retry_attempts)

    @property
    def mean_retry_delay_seconds(self) -> float | None:
        """Average backoff scheduled, or ``None`` before anything was retried."""
        if self.retries_scheduled == 0:
            return None
        return self.retry_delay_seconds / self.retries_scheduled

    @property
    def mean_fetch_seconds(self) -> float | None:
        """Average fetch time, or ``None`` before anything has been fetched."""
        if self.pages_fetched == 0:
            return None
        return self.fetch_seconds / self.pages_fetched

    @property
    def making_progress(self) -> bool:
        """Whether this node has ever completed a crawl iteration.

        Deliberately "ever" rather than "recently": a rate needs two readings
        and a window, and inventing one here would put a health policy inside
        a read model. A caller wanting liveness over time samples this.
        """
        return self.working_iterations > 0
