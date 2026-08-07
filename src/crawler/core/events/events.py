"""Concrete domain events emitted by the crawler."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import (
    CrawlPriority,
    FailureState,
    NodeStatus,
    RateOutcome,
    RobotsStatus,
)
from crawler.core.events.base import DomainEvent
from crawler.core.models import Heartbeat, MembershipSnapshot, NodeInfo, RateState
from crawler.core.value_objects import URL, DomainName, EnvelopeID, NodeID, URLFingerprint


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatReceived(DomainEvent):
    """A node's heartbeat was received and recorded."""

    heartbeat: Heartbeat


@dataclass(frozen=True, slots=True, kw_only=True)
class URLDiscovered(DomainEvent):
    """A new URL was discovered while parsing a fetched page."""

    url: URL
    depth: int
    parent: URL | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class OwnershipChanged(DomainEvent):
    """Responsibility for a domain moved to a different node."""

    domain: DomainName
    new_owner: NodeID
    previous_owner: NodeID | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeJoined(DomainEvent):
    """A node joined the cluster and entered the hash ring."""

    node: NodeInfo


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeLeft(DomainEvent):
    """A node left the cluster, voluntarily or by liveness timeout."""

    node_id: NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class RateUpdated(DomainEvent):
    """A domain's rate-limiter state changed."""

    state: RateState


@dataclass(frozen=True, slots=True, kw_only=True)
class URLQueued(DomainEvent):
    """A URL was accepted into this node's local frontier."""

    url: URL
    priority: CrawlPriority
    depth: int
    frontier_depth: int


@dataclass(frozen=True, slots=True, kw_only=True)
class URLDequeued(DomainEvent):
    """A URL was selected for dispatch and left the frontier.

    ``priority`` is the entry's *base* priority. The effective priority it
    was scheduled at — after ageing — is an internal frontier concern and is
    recorded in the frontier's own debug log rather than lifted through the
    port.
    """

    url: URL
    priority: CrawlPriority
    frontier_depth: int


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchStarted(DomainEvent):
    """A request was issued for a URL."""

    url: URL
    domain: DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchCompleted(DomainEvent):
    """A response was received in full.

    Completion means the transfer finished, not that the server was happy:
    a ``404`` is a completed fetch. Failure is reserved for the cases where
    no response arrived.
    """

    url: URL
    final_url: URL
    status_code: int
    elapsed_seconds: float
    content_length: int
    redirect_count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchFailed(DomainEvent):
    """No response was obtained for a URL."""

    url: URL
    reason: str
    elapsed_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseStarted(DomainEvent):
    """A fetched document was handed to the parser."""

    url: URL
    content_length: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseCompleted(DomainEvent):
    """A document was parsed and its links extracted."""

    url: URL
    number_of_links: int
    parse_duration_seconds: float
    encoding: str


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchAllowed(DomainEvent):
    """Politeness cleared a candidate for dispatch."""

    domain: DomainName
    url: URL
    remaining_tokens: float


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchBlocked(DomainEvent):
    """Politeness held a candidate back; it remains queued.

    ``retry_after_until`` is set only when an explicit Retry-After deadline
    was the cause, as opposed to an empty token bucket.
    """

    domain: DomainName
    url: URL
    reason: str
    retry_after_until: datetime | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TokenConsumed(DomainEvent):
    """A domain's token bucket was charged for a dispatch."""

    domain: DomainName
    tokens_consumed: float
    remaining_tokens: float


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryAfterRegistered(DomainEvent):
    """A domain asked to be left alone until a deadline."""

    domain: DomainName
    retry_after_until: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class URLForwardPrepared(DomainEvent):
    """A URL owned by another node was packaged for forwarding.

    Prepared, not sent. Preparing and transmitting stay separate events
    because they can fail independently: an envelope is always prepared, and
    only then does the network get a chance to lose it.
    """

    url: URL
    destination_node: NodeID
    priority: CrawlPriority


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatPublished(DomainEvent):
    """This node announced itself to the cluster.

    A statement that the signal was *written*, not that anything read it.
    """

    node_id: NodeID
    sequence: int
    sent_at: datetime
    status: NodeStatus
    version: str
    latency_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class MembershipObserved(DomainEvent):
    """The cluster was observed, and a snapshot taken.

    Emitted on every observation, whether or not anything changed. An
    unchanged cluster is itself a fact worth having a record of: it is the
    difference between "nothing happened" and "nobody looked".
    """

    snapshot: MembershipSnapshot
    latency_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeAppeared(DomainEvent):
    """A node was present in this observation and absent from the last.

    Ordinarily a node starting up, but equally one whose heartbeat lapsed
    briefly and came back. The event records the change in what was
    *observed*; it does not claim the node just joined the cluster.
    """

    node_id: NodeID
    first_seen_at: datetime
    status: NodeStatus
    cluster_size: int


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeDisappeared(DomainEvent):
    """A node was present in the last observation and absent from this one.

    **This means "missing from the latest observation". It does not mean
    "failed".** The distinction is the whole point of the event, and
    conflating the two is the mistake this milestone exists to avoid.

    A node leaves an observation for several ordinary reasons: it shut down
    cleanly, it is mid-redeploy, its heartbeat expired while it was briefly
    slow, or the coordination store hiccuped and the read came back short.
    Only some of those are failures, and telling them apart needs a policy —
    how long an absence must last, how many observations must agree, what to
    do about it — that lives in :class:`~crawler.core.config.FailureDetectionConfig`
    and the detector reading it, not here.

    So nothing acts on *this* event. Ownership is not reassigned, work is not
    redistributed, and the node is not concluded unavailable. It is a record
    that the cluster's membership looked different this time. The verdict
    built on top of a run of these is :class:`NodeSuspected`, and later
    :class:`NodeUnavailable` — one absence is never enough for either.

    Attributes:
        node_id: The node missing from this observation.
        last_seen_at: When it last published, according to the previous
            snapshot. How long ago that was is for a later policy to weigh.
        last_status: What it said about itself when it was last seen.
        cluster_size: How many nodes were observed *after* it went missing.
    """

    node_id: NodeID
    last_seen_at: datetime
    last_status: NodeStatus
    cluster_size: int


@dataclass(frozen=True, slots=True, kw_only=True)
class URLAccepted(DomainEvent):
    """A URL was seen for the first time and recorded as seen.

    The moment a URL enters the crawl. Emitted before anything schedules it —
    deduplication decides whether a URL is *new*, never whether or when it is
    crawled.
    """

    url: URL
    fingerprint: URLFingerprint | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class URLSeen(DomainEvent):
    """A URL was rejected as one already recorded.

    High-volume by nature: most links on most pages point somewhere already
    known, and suppressing them is the filter working rather than anything
    going wrong.

    May be a false positive — the filter answers "probably seen" — in which
    case a genuinely new URL is dropped. That is the trade the filter makes,
    and it is why this carries the fingerprint: a URL wrongly suppressed can
    only be investigated through the bits it mapped to.
    """

    url: URL
    fingerprint: URLFingerprint | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeSent(DomainEvent):
    """An envelope was acknowledged by the node that owns its URL.

    ``duplicate`` records that the receiver had already enqueued this
    envelope. That is still a delivery — the work is queued exactly once —
    so it is reported here rather than raised as a failure.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    url: URL
    payload_bytes: int
    latency_seconds: float
    attempts: int
    duplicate: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeReceived(DomainEvent):
    """An envelope arrived from another node and was admitted.

    ``source_node`` comes from a transport header rather than the envelope,
    so it is advisory: it identifies who sent the bytes, and nothing is
    decided on it.
    """

    envelope_id: EnvelopeID
    url: URL
    payload_bytes: int
    duplicate: bool = False
    source_node: NodeID | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeRejected(DomainEvent):
    """An incoming envelope was refused and no work was queued.

    ``envelope_id`` is ``None`` when the payload could not be parsed far
    enough to establish one, which is itself the reason for most rejections.
    """

    reason: str
    status_code: int
    payload_bytes: int
    envelope_id: EnvelopeID | None = None
    url: URL | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeRetried(DomainEvent):
    """A transient failure delayed an envelope, which will be sent again.

    Emitted before the wait, so the delay is visible while it is happening
    rather than only in hindsight.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    attempt: int
    max_attempts: int
    delay_seconds: float
    reason: str


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeSuspected(DomainEvent):
    """A node has been absent long enough to be worth reporting.

    The first verdict in the chain, and deliberately the weakest one. Where
    :class:`NodeDisappeared` records a single observation coming back short,
    this records that *several consecutive* observations agreed — which is
    the smallest amount of evidence worth naming, and still not enough to
    take anything away from the node.

    Suspicion is reversible and expected to reverse. A rolling deploy, a
    garbage-collection pause, a slow store: all of these produce this event
    on a cluster that is working correctly, which is why it logs at WARNING
    rather than ERROR and why, by default, a suspected node keeps its
    domains. Acting on suspicion alone would mean reassigning a node's work
    every time it was restarted.

    Attributes:
        node_id: The node now suspected.
        missed_observations: Consecutive observations it was absent from.
        last_seen_at: When it last published, or ``None`` if this detector
            has never observed it.
        threshold: The configured number of absences that triggered this, so
            the record explains itself without the reader having to look up
            the deployment's configuration.
        cluster_size: How many nodes the detector tracks.
    """

    node_id: NodeID
    missed_observations: int
    threshold: int
    cluster_size: int
    last_seen_at: datetime | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeUnavailable(DomainEvent):
    """A node has been absent long enough for the cluster to stop waiting.

    The verdict that has consequences: an unavailable node leaves the ring,
    and its domains move to the nodes that remain. It is reached only from
    :class:`NodeSuspected` and only after a second, larger threshold, so
    there is always an interval in which the cluster has noticed and not yet
    acted — the interval a node being redeployed passes through untouched.

    **Unavailable is not the same as dead.** The node may be running
    perfectly and merely unreachable from here; a partition looks exactly
    like a failure from one side of it. What the event claims is that this
    observer cannot see the node and has stopped waiting, which is a
    statement about the observer's view as much as about the node. Recovery
    is therefore always possible and always expected to work — see
    :class:`NodeRecovered`.

    Attributes:
        node_id: The node now concluded unavailable.
        missed_observations: Consecutive observations it was absent from.
        threshold: The configured number of absences that triggered this.
        suspected_for_seconds: How long it sat suspected before this, which
            is the number that says whether the thresholds are tuned sanely.
        last_seen_at: When it last published, or ``None`` if never observed.
        cluster_size: How many nodes the detector tracks.
    """

    node_id: NodeID
    missed_observations: int
    threshold: int
    suspected_for_seconds: float
    cluster_size: int
    last_seen_at: datetime | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeRecovered(DomainEvent):
    """A node that was suspected or unavailable is publishing again.

    Recovery needs no special mechanism: the node resumes heartbeating, the
    next observation sees it, and the ring is rebuilt to include it again.
    That is the whole protocol, and it is the same code path that admits a
    node joining for the first time — which is why a returning node needs no
    hand-off, no state transfer, and no agreement with anyone.

    ``previous_state`` distinguishes the two cases worth telling apart. A
    node recovering from ``SUSPECTED`` never lost its domains, so nothing
    moves. One recovering from ``UNAVAILABLE`` was off the ring, so rejoining
    moves roughly ``1/N`` of domains back onto it.

    Attributes:
        node_id: The node that came back.
        previous_state: What it was concluded to be before this observation.
        unavailable_for_seconds: How long it held that state.
        cluster_size: How many nodes the detector tracks.
    """

    node_id: NodeID
    previous_state: FailureState
    unavailable_for_seconds: float
    cluster_size: int


@dataclass(frozen=True, slots=True, kw_only=True)
class OwnershipRebuilt(DomainEvent):
    """The hash ring was rebuilt from the currently participating nodes.

    This is how ownership recovery happens, and the event is named for the
    mechanism rather than the intent: nothing migrates a domain from one node
    to another. Membership changes, every node recomputes the same ring from
    it, and ownership follows as a consequence. There is no hand-off to get
    wrong, no partially-migrated state, and no protocol between the old owner
    and the new one.

    ``domains_reassigned`` counts only the domains the caller asked about.
    Ownership is a pure function over an unbounded keyspace, so the total
    number of domains that changed hands is not a quantity that exists —
    ``domains_examined`` is reported alongside it precisely so a zero can be
    read correctly.

    Attributes:
        added_nodes: Nodes the rebuild put on the ring.
        removed_nodes: Nodes the rebuild took off it.
        cluster_size: Ring membership after the rebuild.
        domains_examined: How many domains were checked for a change of owner.
        domains_reassigned: How many of those changed owner.
        duration_seconds: How long the rebuild took.
    """

    added_nodes: tuple[NodeID, ...]
    removed_nodes: tuple[NodeID, ...]
    cluster_size: int
    domains_examined: int
    domains_reassigned: int
    duration_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class ClusterRecovered(DomainEvent):
    """No tracked node is suspected or unavailable any more.

    An edge, not a level: emitted on the observation that ends a degraded
    period, and not on the thousands of healthy observations that follow it.
    A cluster that has never degraded never produces this event, which is
    what makes its presence in a log meaningful.

    ``degraded_for_seconds`` is the number an incident review actually wants:
    how long the cluster spent with at least one node suspected or
    unavailable, measured from the observation that first found one.

    Attributes:
        cluster_size: How many nodes the detector tracks.
        healthy_nodes: All of them, by definition — carried so the record is
            readable on its own.
        degraded_for_seconds: How long the cluster was not fully healthy.
        observations_degraded: How many observations that spanned.
    """

    cluster_size: int
    healthy_nodes: tuple[NodeID, ...]
    degraded_for_seconds: float
    observations_degraded: int


@dataclass(frozen=True, slots=True, kw_only=True)
class RateIncreased(DomainEvent):
    """A domain's permitted rate rose after a run of good responses.

    The additive half of AIMD, and the cautious half. It fires only after
    ``successes_before_increase`` consecutive prompt successes, so a domain
    that is merely intermittently healthy never reaches it — which is what
    stops the rate hunting up and down around a site's real limit.

    ``consecutive_successes`` is the run that earned the increase, reported
    so a log line explains itself. It is reset by the increase: earning one
    step does not bank credit towards the next.

    Attributes:
        domain: The site whose rate rose.
        previous_rate: Requests per second before.
        new_rate: Requests per second after.
        step: How much was added. Smaller than the difference only when the
            ceiling truncated the increase.
        consecutive_successes: Successes that earned it.
        at_maximum: Whether the domain is now held at the configured ceiling,
            where further successes will change nothing.
    """

    domain: DomainName
    previous_rate: float
    new_rate: float
    step: float
    consecutive_successes: int
    at_maximum: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class RateDecreased(DomainEvent):
    """A domain's permitted rate fell after evidence of congestion.

    The multiplicative half, and the immediate one. Unlike an increase this
    needs no run to justify it: one throttle, server error, or timeout is
    acted on at once. The asymmetry is deliberate and is what makes the
    scheme safe — being too fast harms the site being crawled, while being
    too slow only costs the crawler time.

    ``outcome`` names what was observed rather than what it means, so the
    record stays readable when the classification is later disagreed with.

    Attributes:
        domain: The site whose rate fell.
        previous_rate: Requests per second before.
        new_rate: Requests per second after.
        multiplier: The factor applied.
        outcome: The observation that triggered it.
        consecutive_failures: Congestion signals in a row, including this
            one. A rising count while the rate falls means backing off is
            not yet working.
        at_minimum: Whether the domain is now held at the configured floor.
            Worth attention: the crawler has backed off as far as it is
            permitted to and the site is still unhappy.
    """

    domain: DomainName
    previous_rate: float
    new_rate: float
    multiplier: float
    outcome: RateOutcome
    consecutive_failures: int
    at_minimum: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryAfterApplied(DomainEvent):
    """A site's explicit ``Retry-After`` was honoured, and the rate cut.

    Distinct from :class:`RetryAfterRegistered`, which records the politeness
    gate accepting a deadline. This records the *policy* reacting to one, and
    the two are different facts at different layers: the gate answers "may
    this domain be contacted right now", and the policy answers "how fast
    should it be crawled once it may be". A site that asks to be left alone
    has answered both questions at once, so one header produces both events.

    Both halves matter. Honouring only the deadline would have the crawler
    wait exactly as long as asked and then resume at the very rate that
    provoked the request — which is how a crawler gets itself blocked while
    believing it is being polite.

    Attributes:
        domain: The site that asked.
        retry_after_seconds: The delay requested.
        retry_after_until: When the delay expires.
        previous_rate: Requests per second before the accompanying decrease.
        new_rate: Requests per second after it.
    """

    domain: DomainName
    retry_after_seconds: float
    retry_after_until: datetime
    previous_rate: float
    new_rate: float


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsRetrieved(DomainEvent):
    """A host's ``robots.txt`` was fetched and read.

    Emitted once per origin per cache lifetime rather than per URL, which is
    what makes it a useful signal: a node emitting one of these per page is a
    node whose cache is not working.

    Attributes:
        origin: Scheme, host, and non-default port the file was published at.
        status: Whether it was fetched, absent, or unreachable.
        rule_count: Lines applying to this crawler. Zero is ordinary — most
            files address somebody else.
        crawl_delay_seconds: The interval the host asked for, or ``None``.
        content_length: Bytes received.
    """

    origin: str
    status: RobotsStatus
    rule_count: int
    crawl_delay_seconds: float | None = None
    content_length: int = 0


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsDenied(DomainEvent):
    """A URL was not fetched because ``robots.txt`` forbids it.

    Not a failure, and deliberately not modelled beside one. The crawler asked
    whether it was permitted to make a request, was told no, and obeyed — which
    is the protocol working, not the crawler breaking.

    Attributes:
        url: The URL that was not requested.
        reason: Why — a disallowing rule, or an unreachable ``robots.txt``.
        status: Where the rules behind the decision came from.
        matched_rule: The line that decided it, when a line did.
    """

    url: URL
    reason: str
    status: RobotsStatus
    matched_rule: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class LinksWithheld(DomainEvent):
    """A page's links were not placed because it declared ``nofollow``.

    Recorded because the alternative is invisible: a page with fifty links
    that contributes nothing to the frontier looks exactly like a page with
    none, and an operator investigating a crawl that stopped expanding needs
    those two apart.

    Attributes:
        url: The page that declared the directive.
        withheld: How many links were discovered and not placed.
    """

    url: URL
    withheld: int


@dataclass(frozen=True, slots=True, kw_only=True)
class CanonicalHonoured(DomainEvent):
    """A page named another URL on its own host, and the crawler believed it.

    Published only when the claim moved something: a page naming *itself* —
    the overwhelming majority — publishes nothing, because an event per page
    reporting that nothing happened would bury the two cases that matter.

    Attributes:
        source_url: The page that made the claim.
        canonical_url: The URL it named, which entered the crawl as an
            ordinary discovery.
    """

    source_url: URL
    canonical_url: URL


@dataclass(frozen=True, slots=True, kw_only=True)
class CanonicalRejected(DomainEvent):
    """A page named a URL on a host it does not serve, and was refused.

    The security boundary, made observable. A single occurrence is unremarkable
    — syndicated content and misconfigured CDNs both produce cross-host
    canonicals honestly — but a host producing them in volume is either
    misconfigured or trying to bar URLs it does not own from the crawl, and
    those two are worth telling apart by looking.

    Attributes:
        source_url: The page that made the claim.
        declared_url: The URL it named, retained precisely because it was
            refused: a counter alone would say something happened without
            saying what, which is not enough to investigate.
        reason: Why the claim was refused, as a token.
    """

    source_url: URL
    declared_url: URL
    reason: str


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryScheduled(DomainEvent):
    """A fetch failed transiently and the URL was requeued for another attempt.

    Carries both attempt numbers rather than one. ``attempt_number`` is what
    just failed and ``next_attempt_number`` is what was scheduled, and a
    consumer counting either alone would answer a different question: the
    first says how far into its budget a URL has got, the second says what is
    now queued.

    Attributes:
        url: The URL that will be attempted again.
        domain: Its domain — the thing the backoff was registered against.
        attempt_number: The attempt that failed, 1-based.
        next_attempt_number: The attempt now queued.
        delay_seconds: How long the domain was held before it may be
            contacted again.
        failure: A short, stable description of what failed — ``http-503``,
            ``FetchTimeoutError``.
        status_code: The response status, when the server answered at all.
    """

    url: URL
    domain: DomainName
    attempt_number: int
    next_attempt_number: int
    delay_seconds: float
    failure: str
    status_code: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryExhausted(DomainEvent):
    """A URL failed its last permitted attempt and will not be tried again.

    The event an operator watching for abandoned work reads. Deliberately
    distinct from a URL that was never retried at all: a ``404`` is a definite
    answer and costs one request, while this is the crawler giving up on
    something it believed was temporary and spending its whole budget finding
    out otherwise.

    Attributes:
        url: The URL that was given up.
        domain: Its domain.
        attempts: How many attempts were made in total.
        failure: A short, stable description of the final failure.
        status_code: The final response status, when the server answered.
    """

    url: URL
    domain: DomainName
    attempts: int
    failure: str
    status_code: int | None = None
