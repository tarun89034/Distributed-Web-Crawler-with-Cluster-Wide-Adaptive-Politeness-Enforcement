"""Enumerations forming the crawler's domain vocabulary."""

from enum import IntEnum, StrEnum


class NodeStatus(StrEnum):
    """Lifecycle state a crawler node **declares about itself**.

    Carried inside the node's own heartbeat, so every value here is a
    self-report. In practice it is nearly always ``ACTIVE``: the field exists
    so a node can announce a state it genuinely knows — draining ahead of a
    planned shutdown, say — rather than leaving observers to infer it from
    silence.

    What an observer *concludes* about a node is
    :class:`FailureState`, which is a different question with a different
    answer. A node cannot honestly declare itself ``DEAD``, because a node
    that has stopped publishing declares nothing at all.
    """

    ACTIVE = "active"
    SUSPECTED = "suspected"
    DEAD = "dead"


class FailureState(StrEnum):
    """What an *observer* has concluded about a node's availability.

    Deliberately not :class:`NodeStatus`. The two look similar and answer
    opposite questions:

    ===================  ==========================================
    :class:`NodeStatus`  What a node **declares about itself**, sent
                         inside its own heartbeat. A node can only
                         declare something while it is publishing,
                         which is why it is always ``ACTIVE`` in
                         practice — a node that has stopped speaking
                         declares nothing.
    :class:`FailureState`  What an observer **concludes about a node**
                         from the absence of those declarations. It
                         is reached without the node's participation,
                         and is the only one of the two that can say
                         anything about a node that is gone.
    ===================  ==========================================

    Merging them would mean a node could talk itself out of being
    unavailable, or that an observer's verdict would be indistinguishable
    from a self-report in a log line. Keeping them apart is also what lets a
    node declare ``SUSPECTED`` about itself (draining before a planned
    shutdown) while every observer still holds it ``HEALTHY``, which is
    exactly the truth in that moment.

    The permitted transitions are::

        (unseen) ──▶ HEALTHY ──▶ SUSPECTED ──▶ UNAVAILABLE
                        ▲            │              │
                        │            ▼              ▼
                        └───────── RECOVERED ◀──────┘

    A node is **never** promoted straight from ``HEALTHY`` to
    ``UNAVAILABLE``: crossing ``SUSPECTED`` is what makes a brief absence
    survivable, and the configuration that would allow the shortcut is
    rejected rather than merely discouraged. See
    :class:`~crawler.core.config.FailureDetectionConfig`.
    """

    #: Observed recently enough, by the configured timeout. The ordinary
    #: state, and the only one that carries no history.
    HEALTHY = "healthy"

    #: Missing from enough consecutive observations to be worth reporting,
    #: but not enough to act on. A redeploy, a slow tick, or a short network
    #: blip all look like this, so nothing is taken away from a suspected
    #: node by default.
    SUSPECTED = "suspected"

    #: Missing for long enough that the cluster stops waiting for it. This is
    #: the state that removes a node from the ring and moves its domains.
    UNAVAILABLE = "unavailable"

    #: Seen again after being suspected or unavailable. A distinct state
    #: rather than an immediate return to ``HEALTHY`` so that "came back" is
    #: observable exactly once, in one observation, instead of having to be
    #: inferred from a state that no longer differs from never having left.
    RECOVERED = "recovered"


class CheckStatus(StrEnum):
    """Outcome of one operational check.

    Deliberately four values rather than a boolean, because operations needs
    to distinguish three kinds of "not passed" that a boolean flattens into
    one. A check that *warned* found something worth an operator's attention
    and did not find a fault; one that *failed* found a fault; one that was
    *skipped* found nothing because it did not run. Reporting a skipped check
    as a failure would have a node that deliberately does not use forwarding
    look broken, and reporting it as a pass would claim evidence nobody
    gathered.
    """

    #: The check ran and found what it expected.
    PASSED = "passed"

    #: The check ran, found nothing broken, and found something worth saying.
    WARNED = "warned"

    #: The check ran and found a fault.
    FAILED = "failed"

    #: The check did not run, because it does not apply to this deployment.
    SKIPPED = "skipped"


class HealthStatus(StrEnum):
    """How a node describes its own fitness to serve.

    Three values, matching what an orchestrator and a load balancer each need
    to know. ``DEGRADED`` is the one that earns its place: a node whose
    coordination store is unreachable is still crawling the domains it
    already holds and still answering peers, so removing it from service
    would turn a partial outage into a larger one. It is not healthy and it
    is not useless, and a two-valued status forces it to be reported as one
    or the other.
    """

    #: Everything the node depends on is working.
    HEALTHY = "healthy"

    #: Something is wrong, and the node can still do useful work.
    DEGRADED = "degraded"

    #: The node cannot do useful work.
    UNHEALTHY = "unhealthy"


class ShutdownPhase(StrEnum):
    """Where a node is in an orderly stop.

    Named phases rather than a boolean, because the order matters and an
    operator watching a stop needs to know which step is taking the time. A
    node stuck in ``DRAINING`` is waiting for in-flight work; one stuck in
    ``CLOSING`` is waiting on a socket. Those want different responses.
    """

    #: Not stopping.
    RUNNING = "running"

    #: Background loops stopped. No new work is accepted or generated.
    QUIESCING = "quiescing"

    #: Waiting for work already in flight to finish.
    DRAINING = "draining"

    #: Writing out what must survive the process.
    FLUSHING = "flushing"

    #: Releasing sockets, pools, and sessions.
    CLOSING = "closing"

    #: Finished.
    STOPPED = "stopped"


class RateOutcome(StrEnum):
    """What a completed request implies about a domain's tolerable rate.

    These are the signals a rate policy can act on, distinguished by what
    they say about *load* rather than by HTTP status alone. A ``404`` and a
    ``200`` are both evidence the site is coping; a ``503`` and a timeout are
    both evidence it is not.
    """

    #: The request completed and the site coped. Evidence the rate is safe.
    SUCCESS = "success"

    #: The site explicitly asked for less traffic (``429``, ``Retry-After``).
    #: The strongest signal available, because it is not inferred.
    THROTTLED = "throttled"

    #: The site failed under load (``5xx``). Evidence the rate is too high.
    SERVER_ERROR = "server-error"

    #: The request timed out — congestion, indistinguishable from overload
    #: from the client's side, and treated as a load signal.
    TIMEOUT = "timeout"

    #: The request was refused for reasons unrelated to load (``404``,
    #: ``403``). Carries no rate information and must not drive a change.
    CLIENT_ERROR = "client-error"


class RobotsDirective(StrEnum):
    """Directives a page may declare via ``<meta name="robots">``.

    The parser records what the page said and forms no opinion: deciding
    whether to honour ``noindex`` is policy, and policy is not the parser's
    business. :class:`~crawler.application.services.CrawlerService` is where
    the decision is taken — ``NOFOLLOW`` withholds the page's links from
    placement, and ``NOINDEX`` is recorded and acted on nowhere, because this
    crawler maintains no index to exclude a page from.
    """

    #: The page may be indexed.
    INDEX = "index"

    #: The page asks not to be indexed.
    NOINDEX = "noindex"

    #: Links on the page may be followed.
    FOLLOW = "follow"

    #: Links on the page are asked not to be followed.
    NOFOLLOW = "nofollow"


class CanonicalOutcome(StrEnum):
    """What became of one page's ``<link rel="canonical">`` claim.

    Three outcomes rather than a boolean, because the middle one is neither of
    the other two and hiding it would make the common case look like an event.
    The overwhelming majority of pages that declare a canonical declare
    *themselves*, and counting those as "honoured" would drown the two cases
    an operator actually wants to see: a claim that moved work into the crawl,
    and a claim that was refused.

    The distinction is also the security boundary made visible. ``REJECTED``
    means a page tried to speak for a host it does not serve, and a rising
    count of it is worth looking at.
    """

    #: The claim named the page itself. Nothing to do, and nothing to report.
    SELF_REFERENTIAL = "self-referential"

    #: The claim named another URL on the same host, and was believed. The
    #: URL enters the crawl as an ordinary discovery.
    HONOURED = "honoured"

    #: The claim named a URL on a different host, and was refused. Recorded
    #: and acted on nowhere — see ``CanonicalPolicy`` for why this is not
    #: configurable.
    REJECTED = "rejected"


class RobotsStatus(StrEnum):
    """Where a host's ``robots.txt`` rules came from.

    Carried on every :class:`~crawler.core.models.RobotsVerdict` because the
    three cases are operationally different and a bare allow/deny hides which
    one applied. A host allowed because it published no ``robots.txt`` and a
    host allowed because its rules permit this path look identical in a
    counter and need different investigation.
    """

    #: ``robots.txt`` was retrieved and parsed; its rules apply.
    FETCHED = "fetched"

    #: The host answered ``4xx``. There are no rules, so nothing is
    #: restricted — the standard reading of an absent ``robots.txt``.
    MISSING = "missing"

    #: The host answered ``5xx``, or no response arrived at all. Whether that
    #: permits crawling is a deployment decision, not a fact about the host;
    #: see ``CRAWLER_ROBOTS_ON_UNREACHABLE``.
    UNREACHABLE = "unreachable"


class CrawlStatus(StrEnum):
    """How one turn of the crawl loop ended.

    Six outcomes rather than success/failure, because the loop above them
    responds differently to each and an operator reading a counter needs them
    apart. ``IDLE`` is the one that would be lost to a boolean: it is neither
    a success nor a failure, but the ordinary state of a healthy crawler that
    has caught up with its own frontier.

    The three failures are separated by *which stage* failed, because that
    decides what the observation means. A fetch failure is evidence about the
    site and is reported to the rate controller; a parse failure is evidence
    about the document and is not, since the server served the request
    perfectly well; a routing failure happened after the page was already
    crawled successfully.

    ``ROBOTS_DENIED`` is deliberately none of those. Nothing failed: the
    crawler asked whether it was permitted to fetch a URL, was told no, and
    obeyed. Folding it into a failure counter would make a well-behaved
    crawler on a restrictive site look like a broken one.
    """

    #: A page was fetched, parsed, and its links routed.
    COMPLETED = "completed"

    #: Nothing was dispatchable — an empty frontier, or every candidate held
    #: back by politeness. The loop waits; nothing is wrong.
    IDLE = "idle"

    #: ``robots.txt`` forbids this URL, so it was never requested.
    ROBOTS_DENIED = "robots-denied"

    #: No usable response was obtained — either nothing arrived at all, or
    #: the server answered with a status this node treats as transient and
    #: the document was therefore never handed to the parser. One outcome
    #: rather than two because the loop above responds to both identically:
    #: no page was produced, and the URL may be worth another attempt.
    FETCH_FAILED = "fetch-failed"

    #: A response arrived and could not be parsed.
    PARSE_FAILED = "parse-failed"

    #: The page was crawled; one or more discovered URLs could not be placed.
    ROUTING_FAILED = "routing-failed"


class CrawlPriority(IntEnum):
    """Scheduling priority of a frontier entry; lower values dequeue first."""

    HIGH = 0
    NORMAL = 1
    LOW = 2
