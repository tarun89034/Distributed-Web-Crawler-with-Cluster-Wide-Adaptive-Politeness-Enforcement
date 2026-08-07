"""Helpers for the crawl-loop tests.

Three properties make this suite deterministic, and each is deliberate.

**Nothing waits.** Every clock and every sleep is injected. A "slow fetch" is
a number on a constructed result, and an idle worker's wait is a recorded
delay rather than an elapsed one. There is no timing assertion in these tests
because there is no timing.

**The web is a model, not a mock.** :class:`FakeWeb` is a small site map — a
URL to a page with links on it — and the fetcher serves from it. Driving the
crawler against one is a genuine closed loop: what is fetched decides what is
discovered, what is discovered decides what is fetched next, and the crawl
terminates because deduplication says so rather than because a script ran
out. That is what lets an integration test *observe* termination instead of
asserting it about a fixed sequence.

**Only the edges are substituted.** The frontier, scheduler, politeness gate,
router, ring, deduplication service, and Bloom filter are all the production
classes. What is faked is the network and the store beneath the filter, which
are precisely the two things a unit test may not have.
"""

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random
from typing import Final

from crawler.application.services import (
    CrawlerService,
    DeduplicationService,
    ForwardingService,
    RoutingService,
    SchedulerService,
)
from crawler.core.config import (
    DEFAULT_RETRY_STATUS_CODES,
    CrawlerConfig,
    FrontierConfig,
    RateLimiterConfig,
    RetryConfig,
    RobotsConfig,
)
from crawler.core.domain import RobotsDirective
from crawler.core.exceptions import BloomFilterError, CrawlerError, NetworkError
from crawler.core.interfaces import CanonicalPolicy, EventPublisher, Frontier
from crawler.core.models import (
    BloomSnapshot,
    FetchContext,
    FetchResult,
    ForwardingEnvelope,
    ForwardingResult,
    ParseResult,
)
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL, DomainName, NodeID, URLFingerprint
from crawler.infrastructure.hashing import (
    ConsistentHashRing,
    HashRingOwnershipResolver,
    Sha256UrlFingerprinter,
)
from crawler.infrastructure.http import (
    ROBOTS_PATH,
    CachingRobotsPolicy,
    SameHostCanonicalPolicy,
)
from crawler.infrastructure.network import BoundedEnvelopeRegistry
from crawler.infrastructure.persistence import SqliteFrontierStore
from crawler.infrastructure.scheduling import (
    DurableFrontier,
    ExponentialBackoffRetryPolicy,
    LocalFrontier,
    PolitenessController,
    RateFeedbackProcessor,
)

#: Fixed origin for every timeline in these tests.
START: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)

#: This node, wherever the identity does not matter.
THIS_NODE: Final = NodeID("node-local")

#: A peer, for the tests that need a URL to belong somewhere else.
PEER_NODE: Final = NodeID("node-peer")

#: An attempt count no test reaches, standing for "this URL never recovers".
_FOREVER: Final = 1_000_000

#: Fixed seed for retry jitter, so a backoff is the same number every run.
_JITTER_SEED: Final = 20260807


class FakeClock:
    """A clock a test moves by hand."""

    __slots__ = ("_now",)

    def __init__(self, start: datetime = START) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> datetime:
        """Move time forward and return the new instant."""
        self._now += timedelta(seconds=seconds)
        return self._now


class RecordingSleep:
    """A sleep that advances a clock instead of waiting.

    Records every requested delay so a test can assert the exact schedule the
    loop asked for. After ``stop_after`` calls it raises
    :class:`asyncio.CancelledError` — precisely how a real shutdown ends a
    worker, so the loop is exercised through its real exit path rather than a
    test-only one.
    """

    __slots__ = ("_clock", "_stop_after", "delays")

    def __init__(self, clock: FakeClock, *, stop_after: int = 0) -> None:
        self._clock = clock
        self._stop_after = stop_after
        self.delays: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)
        self._clock.advance(seconds)
        if self._stop_after and len(self.delays) >= self._stop_after:
            raise asyncio.CancelledError
        # Yield, so the loop behaves like one with a real suspension point.
        await asyncio.sleep(0)


class InMemoryBloomRepository:
    """The seen-URL filter, backed by a set instead of Redis.

    Exact rather than probabilistic, which is the right substitution here: the
    Bloom filter's own error behaviour is pinned by ``test_bloom.py`` against
    the real algorithm, and a crawl test wants deduplication to be *decidable*
    so that a terminating crawl proves the loop terminates rather than proving
    a filter got lucky.

    ``fail_after`` makes the store break on demand, for the tests that check a
    crawl survives losing it.
    """

    __slots__ = ("_calls", "_fail_after", "_fingerprinter", "seen")

    def __init__(self, *, fail_after: int | None = None) -> None:
        self.seen: set[str] = set()
        self._fingerprinter = Sha256UrlFingerprinter()
        self._fail_after = fail_after
        self._calls = 0

    async def check_and_add(self, url: URL) -> bool:
        self._calls += 1
        if self._fail_after is not None and self._calls > self._fail_after:
            raise BloomFilterError("the filter is unavailable")
        key = url.value
        already_seen = key in self.seen
        self.seen.add(key)
        return already_seen

    async def snapshot(self) -> BloomSnapshot:
        return BloomSnapshot(
            estimated_insertions=len(self.seen),
            bit_array_size=8_000,
            hash_functions=7,
            fill_ratio=len(self.seen) / 8_000,
            estimated_false_positive_rate=0.0,
        )

    def fingerprint(self, url: URL) -> URLFingerprint:
        return self._fingerprinter.fingerprint(url)


class Page:
    """One document in a :class:`FakeWeb`.

    ``heals_after`` makes a page *flaky* rather than broken: it serves
    ``status`` for that many fetches and ``200`` from then on. That is what a
    retry test needs and a fixed status cannot express — a host that fails and
    then recovers is the whole case retrying exists for, and asserting against
    a permanently failing one only ever proves the giving-up half.
    """

    __slots__ = ("body", "canonical", "heals_after", "links", "robots", "status")

    def __init__(
        self,
        links: Sequence[str] = (),
        *,
        status: int = 200,
        body: bytes = b"",
        robots: Iterable[RobotsDirective] = (),
        heals_after: int = 0,
        canonical: str | None = None,
    ) -> None:
        self.links = tuple(links)
        self.status = status
        self.body = body
        self.robots = frozenset(robots)
        self.heals_after = heals_after
        self.canonical = canonical


class RobotsFile:
    """One origin's ``robots.txt``, as it would be served.

    ``status`` carries as much meaning as ``text`` here: a ``404`` and a
    ``503`` are the two answers that decide behaviour without saying anything
    about rules, and a test needs to be able to serve either.

    ``text`` may be raw ``bytes``, for the tests about files that are not
    valid UTF-8. The protocol specifies UTF-8 and the web does not always
    comply, so a crawler has to cope with both.
    """

    __slots__ = ("status", "text")

    def __init__(self, text: str | bytes = "", *, status: int = 200) -> None:
        self.text = text
        self.status = status

    @property
    def body(self) -> bytes:
        """The bytes a server would send."""
        return self.text.encode("utf-8") if isinstance(self.text, str) else self.text


class FakeWeb:
    """A site map the fetcher serves and the parser reads back.

    Deliberately not an HTTP server: these tests are about the *loop*, and a
    real socket would add a scheduler of its own between the assertions and
    the thing being asserted. ``test_fetcher.py`` and ``test_parser.py``
    already pin those two components against real bytes.

    ``robots.txt`` is served from here too, by origin, so a crawl test
    describes a site's rules the same way it describes its pages. An origin
    with no entry answers ``404``, which is what most of the web does and what
    every test that predates robots enforcement needs it to do.
    """

    __slots__ = ("_pages", "_robots", "fetched")

    def __init__(self, pages: Mapping[str, Page] | None = None) -> None:
        self._pages = dict(pages or {})
        self._robots: dict[str, RobotsFile] = {}
        self.fetched: list[str] = []

    def add(
        self,
        url: str,
        links: Sequence[str] = (),
        *,
        status: int = 200,
        robots: Iterable[RobotsDirective] = (),
        heals_after: int = 0,
        canonical: str | None = None,
    ) -> "FakeWeb":
        """Add a page and return self, so a site map reads as one expression."""
        self._pages[url] = Page(
            links,
            status=status,
            robots=robots,
            heals_after=heals_after,
            canonical=canonical,
        )
        return self

    def add_robots(self, origin: str, text: str | bytes = "", *, status: int = 200) -> "FakeWeb":
        """Publish a ``robots.txt`` at ``origin`` and return self."""
        self._robots[origin] = RobotsFile(text, status=status)
        return self

    def page(self, url: str) -> Page | None:
        """Return the page at ``url``, or ``None`` for a 404."""
        return self._pages.get(url)

    def robots(self, origin: str) -> RobotsFile | None:
        """Return the ``robots.txt`` at ``origin``, or ``None`` for a 404."""
        return self._robots.get(origin)

    @property
    def size(self) -> int:
        """How many pages exist."""
        return len(self._pages)

    def robots_requests(self) -> list[str]:
        """Return every ``robots.txt`` URL that was fetched, in order.

        The list the single-flight tests assert on: it records each retrieval
        rather than each question, so a repeated entry is a repeated request.
        """
        return [url for url in self.fetched if url.endswith(ROBOTS_PATH)]


class FakeFetcher:
    """Serves a :class:`FakeWeb`, or raises what a test tells it to.

    Satisfies the ``Fetcher`` port structurally, like every other adapter.
    """

    __slots__ = ("_attempts", "_clock", "_elapsed", "_errors", "_heals_after", "_web", "requests")

    def __init__(
        self,
        web: FakeWeb,
        *,
        clock: FakeClock | None = None,
        errors: Mapping[str, NetworkError] | None = None,
        elapsed: float = 0.05,
        heals_after: Mapping[str, int] | None = None,
    ) -> None:
        self._web = web
        self._clock = clock if clock is not None else FakeClock()
        self._errors = dict(errors or {})
        self._elapsed = elapsed
        # How many times each URL in `errors` raises before it starts serving.
        # Absent means forever, which is what every test written before
        # retries existed assumes.
        self._heals_after = dict(heals_after or {})
        self._attempts: dict[str, int] = {}
        self.requests: list[URL] = []

    def attempts(self, url: str) -> int:
        """Return how many times ``url`` has been fetched."""
        return self._attempts.get(url, 0)

    async def fetch(self, context: FetchContext) -> FetchResult:
        url = context.url
        self.requests.append(url)
        self._web.fetched.append(url.value)
        attempt = self._attempts.get(url.value, 0) + 1
        self._attempts[url.value] = attempt
        error = self._errors.get(url.value)
        if error is not None and attempt <= self._heals_after.get(url.value, _FOREVER):
            raise error
        if url.value.endswith(ROBOTS_PATH):
            return self._serve_robots(url)
        page = self._web.page(url.value)
        status = 404 if page is None else page.status
        if page is not None and page.heals_after and attempt > page.heals_after:
            status = 200
        body = _document(url, page.links if page is not None else (), page.robots if page else ())
        return FetchResult(
            requested_url=url,
            final_url=url,
            status_code=status,
            headers={"content-type": "text/html; charset=utf-8"},
            body=body,
            content_type="text/html; charset=utf-8",
            content_length=len(body),
            elapsed_seconds=self._elapsed,
            fetched_at=self._clock(),
        )

    def _serve_robots(self, url: URL) -> FetchResult:
        """Serve the ``robots.txt`` published at ``url``'s origin, or a 404."""
        origin = url.value[: -len(ROBOTS_PATH)]
        published = self._web.robots(origin)
        body = b"" if published is None else published.body
        return FetchResult(
            requested_url=url,
            final_url=url,
            status_code=404 if published is None else published.status,
            headers={"content-type": "text/plain"},
            body=body,
            content_type="text/plain",
            content_length=len(body),
            elapsed_seconds=self._elapsed,
            fetched_at=self._clock(),
        )


class FakeParser:
    """Returns the links a :class:`FakeWeb` page declares.

    Reads them from the page map rather than from the body, so a test can
    describe a site as a graph. ``raises_for`` makes one document unreadable,
    which is the case the parse-failure tests need.
    """

    __slots__ = ("_raises_for", "_web", "parsed")

    def __init__(self, web: FakeWeb, *, raises_for: Iterable[str] = ()) -> None:
        self._web = web
        self._raises_for = set(raises_for)
        self.parsed: list[str] = []

    def parse(self, page: FetchResult) -> ParseResult:
        url = page.final_url
        if url.value in self._raises_for:
            raise CrawlerError(f"cannot decode {url.value}")
        self.parsed.append(url.value)
        entry = self._web.page(url.value)
        links = tuple(URL(link) for link in (entry.links if entry is not None else ()))
        declared = entry.canonical if entry is not None else None
        return ParseResult(
            source_url=url,
            discovered_urls=links,
            meta_robots=entry.robots if entry is not None else frozenset(),
            # Normalised here because the real parser normalises what it
            # extracts, and a policy fed un-normalised input from a fake would
            # be answering a question production never asks it.
            canonical_url=normalize_url(URL(declared)) if declared is not None else None,
            encoding="utf-8",
            parse_duration_seconds=0.001,
        )


class RecordingTransport:
    """A forwarding transport that records envelopes instead of sending them.

    ``fails_for`` makes one destination unreachable, for the tests that check
    a failed forward costs one link and not the page.
    """

    __slots__ = ("_fails_for", "sent")

    def __init__(self, *, fails_for: Iterable[str] = ()) -> None:
        self._fails_for = set(fails_for)
        self.sent: list[ForwardingEnvelope] = []

    async def send(self, envelope: ForwardingEnvelope) -> ForwardingResult:
        if envelope.destination_node.value in self._fails_for:
            raise NetworkError(f"cannot reach {envelope.destination_node.value}")
        self.sent.append(envelope)
        return ForwardingResult(
            destination_node=envelope.destination_node,
            accepted=True,
            duplicate=False,
            attempts=1,
            latency_seconds=0.001,
            payload_bytes=256,
        )


def a_crawler_config(
    *,
    node_id: str = "node-local",
    max_depth: int = 6,
    concurrency: int = 1,
    seeds: Sequence[str] = (),
) -> CrawlerConfig:
    """Return crawl settings sized for a test."""
    return CrawlerConfig(
        node_id=node_id,
        max_depth=max_depth,
        max_concurrent_fetches=concurrency,
        user_agent="TestCrawler/1.0",
        request_timeout_seconds=30.0,
        seed_urls=tuple(seeds),
    )


def a_robots_config(
    *,
    enabled: bool = True,
    ttl_seconds: float = 3600.0,
    cache_size: int = 64,
    on_unreachable: str = "deny",
) -> RobotsConfig:
    """Return robots settings sized for a test.

    A small cache by default, so an eviction test can fill it without
    describing four thousand origins. Every other value is production's.
    """
    return RobotsConfig(
        enabled=enabled,
        ttl_seconds=ttl_seconds,
        cache_size=cache_size,
        max_bytes=512 * 1024,
        on_unreachable=on_unreachable,
    )


def a_retry_config(
    *,
    enabled: bool = True,
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
    multiplier: float = 2.0,
    max_delay_seconds: float = 60.0,
    jitter: bool = False,
    retry_status_codes: Sequence[int] | None = None,
) -> RetryConfig:
    """Return retry settings sized for a test.

    Jitter is **off** by default, which is the one departure from production.
    A test asserting a backoff wants the number the formula produces; the
    jittered path has tests of its own that seed the generator and assert the
    bounds rather than a value.
    """
    return RetryConfig(
        enabled=enabled,
        max_attempts=max_attempts,
        base_delay_seconds=base_delay_seconds,
        multiplier=multiplier,
        max_delay_seconds=max_delay_seconds,
        jitter=jitter,
        retry_status_codes=(
            DEFAULT_RETRY_STATUS_CODES if retry_status_codes is None else tuple(retry_status_codes)
        ),
    )


def a_rate_config(*, rps: float = 1_000.0, lookahead: int = 8) -> RateLimiterConfig:
    """Return politeness settings that never block, for tests about the loop.

    A high rate rather than no gate at all: the production wiring always has
    one, and a test that removed it would exercise a path production does not
    take. The politeness engine's own behaviour is pinned by
    ``test_politeness.py``.
    """
    return RateLimiterConfig(
        default_requests_per_second=rps,
        burst_capacity=1_000,
        dispatch_lookahead=lookahead,
        adaptive=False,
        minimum_requests_per_second=0.1,
        maximum_requests_per_second=10_000.0,
        increase_step=0.1,
        decrease_multiplier=0.5,
        successes_before_increase=5,
        latency_threshold_seconds=2.0,
    )


class Harness:
    """A fully wired crawler over a fake web, with its parts exposed.

    Everything a test asserts against hangs off this: the service under test,
    the frontier it dispatches from, the filter it deduplicates against, and
    the transport it forwards to. Assembled the same way the composition root
    assembles the real thing, which is what makes a passing test here evidence
    about production wiring rather than about this fixture.
    """

    __slots__ = (
        "canonical",
        "clock",
        "deduplication",
        "events",
        "fetcher",
        "forwarding",
        "frontier",
        "parser",
        "politeness",
        "repository",
        "retry",
        "ring",
        "robots",
        "router",
        "scheduler",
        "service",
        "transport",
        "web",
    )

    def __init__(
        self,
        web: FakeWeb,
        *,
        config: CrawlerConfig | None = None,
        clock: FakeClock | None = None,
        peers: Sequence[NodeID] = (),
        fetch_errors: Mapping[str, NetworkError] | None = None,
        parse_errors: Iterable[str] = (),
        forward_failures: Iterable[str] = (),
        dedup_fail_after: int | None = None,
        frontier_size: int = 1_000,
        rate_feedback: bool = True,
        durable_path: Path | str | None = None,
        repository: "InMemoryBloomRepository | None" = None,
        robots: RobotsConfig | None = None,
        events: EventPublisher | None = None,
        retry: RetryConfig | None = None,
        heals_after: Mapping[str, int] | None = None,
        frontier: "Frontier | None" = None,
        canonical: bool | CanonicalPolicy = False,
    ) -> None:
        """Assemble a crawler over ``web``.

        Args:
            durable_path: Journal the frontier to this file. Given the same
                path twice, the second harness is a *restart* of the first —
                which is how the recovery tests are written.
            repository: Reuse an existing seen-URL filter. A restart shares
                the cluster's filter, since in production it lives in Redis
                and outlives any one process; a test that gave the restarted
                node a fresh one would let it re-crawl everything and prove
                nothing about recovery.
            robots: Enforce ``robots.txt`` under these settings. ``None``
                leaves the node without a robots policy at all, which is both
                what ``CRAWLER_ROBOTS_ENABLED=false`` produces and what every
                test written before this milestone assumes.
            events: Publish domain events here — the same object handed to
                every service, exactly as the composition root wires it.
                ``None`` is a node with eventing disabled.
            retry: Retry failed fetches under these settings. ``None`` leaves
                the node without a retry policy at all, which is both what
                ``CRAWLER_RETRY_ENABLED=false`` produces and what every test
                written before this milestone assumes. Jitter is seeded from
                a fixed :class:`random.Random`, so a backoff asserted here is
                the same number on every run.
            heals_after: URLs in ``fetch_errors`` that stop raising after this
                many attempts. Absent means the error is permanent.
            canonical: Act on ``<link rel="canonical">`` claims. ``False``
                leaves the node without a canonical policy at all, which is
                both what ``CRAWLER_CANONICAL_ENABLED=false`` produces and
                what every test written before this milestone assumes.
                ``True`` installs the production policy; a policy object
                installs that instead, for the tests about a policy that
                misbehaves.
            frontier: Dispatch from this instead of a fresh ``LocalFrontier``.
                For the tests that need a frontier which misbehaves — one that
                refuses an enqueue, say — which is otherwise unreachable
                through the harness, since a single worker always frees the
                slot it is about to fill.
        """
        crawler_config = config if config is not None else a_crawler_config()
        self.clock = clock if clock is not None else FakeClock()
        self.web = web
        self.events = events
        self.ring = ConsistentHashRing(virtual_nodes_per_node=64)
        node = NodeID(crawler_config.node_id)
        self.ring.add_node(node)
        for peer in peers:
            self.ring.add_node(peer)
        resolver = HashRingOwnershipResolver(self.ring)

        memory_frontier = LocalFrontier(
            FrontierConfig(max_size=frontier_size, aging_interval_cycles=100),
            clock=self.clock,
        )
        # Exactly the substitution the composition root makes, and the reason
        # every other assertion in these tests holds whichever is in place.
        self.frontier: Frontier = memory_frontier
        if durable_path is not None:
            self.frontier = DurableFrontier(memory_frontier, SqliteFrontierStore(durable_path))
        if frontier is not None:
            self.frontier = frontier
        rate_config = a_rate_config()
        self.politeness = PolitenessController(rate_config, clock=self.clock)
        self.scheduler = SchedulerService(
            self.frontier,
            self.politeness,
            lookahead=rate_config.dispatch_lookahead,
            events=events,
        )
        self.router = RoutingService(
            resolver, self.scheduler, node, clock=self.clock, events=events
        )

        self.repository = (
            repository
            if repository is not None
            else InMemoryBloomRepository(fail_after=dedup_fail_after)
        )
        self.deduplication = DeduplicationService(
            self.repository, Sha256UrlFingerprinter(), clock=self.clock, events=events
        )

        self.transport = RecordingTransport(fails_for=forward_failures)
        self.forwarding = ForwardingService(
            self.transport, BoundedEnvelopeRegistry(64), self.scheduler, node, events=events
        )

        self.fetcher = FakeFetcher(
            web, clock=self.clock, errors=fetch_errors, heals_after=heals_after
        )
        self.parser = FakeParser(web, raises_for=parse_errors)
        # The real policy over the fake fetcher — exactly the substitution the
        # composition root makes, so a test here exercises the production
        # class rather than a stand-in for it.
        self.robots = (
            None
            if robots is None
            else CachingRobotsPolicy(self.fetcher, robots, crawler_config, clock=self.clock)
        )
        # A seeded Random, so a test may assert the exact backoff a retry
        # asked for. The production default is an unseeded instance.
        self.retry = (
            None
            if retry is None
            else ExponentialBackoffRetryPolicy(retry, random=Random(_JITTER_SEED))
        )
        # The production policy, unconfigured because it has nothing to
        # configure: the rule it enforces is not a deployment decision. A
        # policy object may be passed instead of `True` for the tests about
        # what happens when one misbehaves — a seam, so no test has to reach
        # into the service's private state to install one.
        self.canonical: CanonicalPolicy | None = None
        if canonical is True:
            self.canonical = SameHostCanonicalPolicy()
        elif canonical is not False:
            self.canonical = canonical
        self.service = CrawlerService(
            self.scheduler,
            self.fetcher,
            self.parser,
            self.deduplication,
            self.router,
            crawler_config,
            forwarding=self.forwarding,
            rate_feedback=(
                RateFeedbackProcessor(self.politeness, clock=self.clock) if rate_feedback else None
            ),
            robots=self.robots,
            crawl_delay=self.politeness if self.robots is not None else None,
            canonical=self.canonical,
            retry=self.retry,
            retry_backoff=self.politeness if self.retry is not None else None,
            events=events,
            clock=self.clock,
        )

    async def seed(self, *urls: str) -> None:
        """Admit each URL as a starting point."""
        for url in urls:
            await self.service.seed(URL(url))

    async def drain(self, *, limit: int = 200) -> list[str]:
        """Crawl until nothing is dispatchable, and return what was fetched.

        Bounded, so a loop that fails to terminate fails the test rather than
        hanging it. The bound is generous enough that reaching it means a
        genuine defect, not a slow crawl.
        """
        for _ in range(limit):
            outcome = await self.service.crawl_once()
            if outcome.is_idle:
                return list(self.web.fetched)
        raise AssertionError(f"the crawl did not terminate within {limit} iterations")

    def pages_fetched(self) -> list[str]:
        """Return what was fetched, excluding ``robots.txt`` retrievals.

        What most assertions want. A ``robots.txt`` is a request the crawler
        made *about* the crawl rather than part of it, and folding the two
        together would make every expected-pages list depend on how many
        origins happened to be consulted.
        """
        return [url for url in self.web.fetched if not url.endswith(ROBOTS_PATH)]


def _document(url: URL, links: Sequence[str], directives: Iterable[RobotsDirective] = ()) -> bytes:
    """Return a small HTML document linking to ``links``."""
    anchors = "".join(f'<a href="{link}">link</a>' for link in links)
    tokens = ",".join(sorted(directive.value for directive in directives))
    meta = f'<meta name="robots" content="{tokens}">' if tokens else ""
    return (
        f"<html><head><title>{url.value}</title>{meta}</head><body>{anchors}</body></html>"
    ).encode()


def a_site(*, pages: int, links_per_page: int = 2, host: str = "example.com") -> FakeWeb:
    """Return a connected site of ``pages`` pages, each linking to the next few.

    Every page links forward, and the last few link back to the first, so the
    graph contains cycles. That is the point: a crawler that did not
    deduplicate would never finish crawling it.
    """
    web = FakeWeb()
    for index in range(pages):
        links = [
            f"https://{host}/page-{(index + offset) % pages}"
            for offset in range(1, links_per_page + 1)
        ]
        web.add(f"https://{host}/page-{index}", links)
    return web


def domains_of(urls: Iterable[str]) -> set[DomainName]:
    """Return the distinct domains in ``urls``."""
    return {URL(url).domain for url in urls}
