"""Composition root.

Dependency injection in this project is plain constructor injection — no
container library, no service locator. All wiring decisions live here and
nowhere else: this is the only module that instantiates adapters and hands
them to the application services.
"""

from collections.abc import Sequence
from dataclasses import replace
from typing import final

from crawler import __version__
from crawler.application.services import (
    CrawlerService,
    DeduplicationService,
    DomainSource,
    FailureDetector,
    FailurePolicy,
    ForwardingService,
    HeartbeatPublisher,
    MembershipMonitor,
    OwnershipRebuilder,
    OwnershipService,
    RecoveryCoordinator,
    RoutingService,
    SchedulerService,
)
from crawler.core.clock import system_clock
from crawler.core.config import (
    ApplicationConfig,
    ConfigLoader,
    ConfigSource,
    EnvironmentConfigSource,
)
from crawler.core.exceptions import CrawlerError
from crawler.core.interfaces import (
    BloomRepository,
    CanonicalPolicy,
    ConfigurationProvider,
    EnvelopeRegistry,
    Fetcher,
    ForwardingTransport,
    Frontier,
    HeartbeatRepository,
    Parser,
    RatePolicy,
    RateRepository,
    RingMembershipRepository,
    RobotsPolicy,
)
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import URL, NodeID
from crawler.infrastructure.hashing import (
    ConsistentHashRing,
    HashRingOwnershipResolver,
    Sha256UrlFingerprinter,
)
from crawler.infrastructure.http import (
    AiohttpFetcher,
    BeautifulSoupParser,
    CachingRobotsPolicy,
    HttpSessionProvider,
    SameHostCanonicalPolicy,
)
from crawler.infrastructure.messaging import (
    DiagnosticsSubscriber,
    InlineEventDispatcher,
    LoggingSubscriber,
    MetricsSubscriber,
    QueuedEventDispatcher,
)
from crawler.infrastructure.network import (
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
    ForwardingServer,
)
from crawler.infrastructure.observability import (
    HealthMonitor,
    MetricsCollector,
    OperationalServer,
)
from crawler.infrastructure.persistence import (
    RecoveryResult,
    RedisBloomRepository,
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RedisOwnershipRepository,
    RedisRateRepository,
    SqliteFrontierStore,
)

# Aliased on import: `crawler.core.interfaces` also defines a `RetryPolicy`,
# for retrying *fetches*, and this module is the only one that names both.
# The two are unrelated — one retries a Redis command against a coordination
# store, the other decides whether a failed page is worth asking for again —
# and letting the bare name refer to whichever was imported last is how a
# reader ends up tracing the wrong one.
from crawler.infrastructure.persistence import RetryPolicy as RedisRetryPolicy
from crawler.infrastructure.scheduling import (
    AdaptiveRatePolicy,
    ConstantRatePolicy,
    CrawlLoop,
    DurableFrontier,
    ExponentialBackoffRetryPolicy,
    HeartbeatScheduler,
    LocalFrontier,
    PolitenessController,
    RateFeedbackProcessor,
)

_logger = get_logger(__name__)


@final
class CompositionRoot:
    """Holds the assembled object graph for one application instance.

    Pure objects — the ring, resolver, and ownership service — are built
    eagerly, so wiring mistakes surface at startup. Redis-backed objects are
    built on first access instead: creating a pool is a resource acquisition,
    and a process that never reaches the store (``crawler check-config``, for
    one) should not open one. Once created they are cached, so there is
    exactly one pool per root.
    """

    __slots__ = (
        "_bloom_repository",
        "_config",
        "_crawl_loop",
        "_crawler_service",
        "_deduplication_service",
        "_diagnostics_subscriber",
        "_envelope_registry",
        "_envelope_serializer",
        "_event_dispatcher",
        "_failure_detector",
        "_failure_policy",
        "_fetch_retry_policy",
        "_fetcher",
        "_forwarding_client",
        "_forwarding_server",
        "_forwarding_service",
        "_frontier",
        "_hash_ring",
        "_health_monitor",
        "_heartbeat_publisher",
        "_heartbeat_repository",
        "_heartbeat_scheduler",
        "_http",
        "_local_node_id",
        "_logging_subscriber",
        "_membership_monitor",
        "_membership_scheduler",
        "_metrics_collector",
        "_metrics_subscriber",
        "_operational_server",
        "_ownership_rebuilder",
        "_ownership_resolver",
        "_ownership_service",
        "_owns_redis",
        "_parser",
        "_politeness",
        "_rate_feedback_processor",
        "_rate_policy",
        "_rate_repository",
        "_recovery_coordinator",
        "_recovery_domains",
        "_redis",
        "_retry_policy",
        "_ring_membership_repository",
        "_robots_policy",
        "_routing_service",
        "_scheduler_service",
        "_url_fingerprinter",
    )

    def __init__(
        self,
        config: ApplicationConfig,
        *,
        recovery_domains: DomainSource | None = None,
        redis_provider: RedisConnectionProvider | None = None,
    ) -> None:
        """Assemble the graph.

        Args:
            config: The validated configuration every component is built from.
            recovery_domains: Supplies the domains a ring rebuild measures
                reassignment over. Left unset by default, because this
                milestone has no registry of the domains a node holds work
                for — the local frontier is keyed by URL, not domain, and
                inventing an enumeration of it here would put crawl knowledge
                in the composition root. A deployment that has such a
                registry passes it in and gets exact reassignment counts; one
                that does not gets rebuilds that report zero domains
                *examined*, which the result keeps distinct from reporting
                that nothing moved.
            redis_provider: A ready connection provider. Supplied, the root
                uses it instead of building one from ``config``, and does not
                own it — closing the root leaves it open, because whoever
                passed it in is the one that can know when it is finished
                with. Exists so a test can run the real object graph against
                a real in-process Redis, and so a deployment that already
                holds a client need not open a second pool.
        """
        self._config = config
        self._recovery_domains = recovery_domains
        # One ring instance, shared by the resolver and the service: ownership
        # answers must reflect registrations made through the service.
        self._hash_ring = ConsistentHashRing(
            virtual_nodes_per_node=config.hash_ring.virtual_nodes_per_node
        )
        # Parsing needs no I/O, so unlike the fetcher it is built eagerly.
        self._parser = BeautifulSoupParser()
        self._ownership_resolver = HashRingOwnershipResolver(self._hash_ring)
        self._ownership_service = OwnershipService(self._hash_ring, self._ownership_resolver)
        self._retry_policy = RedisRetryPolicy.from_config(config.redis)

        # Event dispatch is built before the services that publish into it,
        # eagerly, because it is pure in-memory state: constructing it opens
        # nothing and starts nothing — the queued strategy's drain task is
        # created on the first publish made inside a running loop. Disabled,
        # the services are handed None and no dispatch machinery exists,
        # the same absent-collaborator wiring robots enforcement uses.
        self._metrics_subscriber: MetricsSubscriber | None = None
        self._logging_subscriber: LoggingSubscriber | None = None
        self._diagnostics_subscriber: DiagnosticsSubscriber | None = None
        self._event_dispatcher: InlineEventDispatcher | QueuedEventDispatcher | None = None
        if config.eventing.enabled:
            if config.eventing.metrics_subscriber:
                self._metrics_subscriber = MetricsSubscriber()
            if config.eventing.logging_subscriber:
                self._logging_subscriber = LoggingSubscriber()
            if config.eventing.diagnostics_subscriber:
                self._diagnostics_subscriber = DiagnosticsSubscriber(clock=system_clock)
            subscribers = tuple(
                subscriber
                for subscriber in (
                    self._metrics_subscriber,
                    self._logging_subscriber,
                    self._diagnostics_subscriber,
                )
                if subscriber is not None
            )
            self._event_dispatcher = (
                QueuedEventDispatcher(subscribers, queue_capacity=config.eventing.queue_capacity)
                if config.eventing.asynchronous
                else InlineEventDispatcher(subscribers)
            )

        # The URL execution pipeline: router -> scheduler -> frontier. The
        # router needs this node's identity to tell local from remote, so the
        # configured node id is converted to its value object exactly here —
        # configuration stays primitives, the domain gets a NodeID.
        self._local_node_id = NodeID(config.crawler.node_id)
        # Durability is a wrapper, not a different queue. `LocalFrontier`
        # decides order either way; `DurableFrontier` adds a journal in front
        # of it. Building it here rather than on first access is deliberate:
        # the scheduler is built eagerly and holds the frontier, and opening
        # the journal at startup is also what proves the path is writable —
        # a node that discovers it cannot persist its queue should discover
        # that before it has a queue, not after.
        memory_frontier = LocalFrontier(config.frontier, clock=system_clock)
        self._frontier: LocalFrontier | DurableFrontier = memory_frontier
        if config.frontier.durable:
            self._frontier = DurableFrontier(
                memory_frontier,
                SqliteFrontierStore(
                    config.frontier.storage_path,
                    synchronous=config.frontier.synchronous,
                    in_flight_retention=config.frontier.in_flight_retention,
                ),
            )
        # Adaptive by default; the constant policy remains reachable for a
        # deployment whose rates were agreed with a site rather than
        # discovered from it. Which one is built is the *only* difference
        # between the two modes — the politeness controller, the scheduler,
        # and the frontier are handed a `RatePolicy` either way and cannot
        # tell them apart.
        self._rate_policy: RatePolicy = (
            AdaptiveRatePolicy.from_config(config.rate_limiter, clock=system_clock)
            if config.rate_limiter.adaptive
            else ConstantRatePolicy.from_config(config.rate_limiter)
        )
        self._politeness = PolitenessController(
            config.rate_limiter, clock=system_clock, rate_policy=self._rate_policy
        )
        # The politeness controller satisfies `RateFeedbackSink` structurally,
        # so the processor takes it without either naming the other's type.
        self._rate_feedback_processor = RateFeedbackProcessor(self._politeness, clock=system_clock)
        # Pure arithmetic over a failure it is handed — no clock, no I/O, no
        # state between calls — so it is built eagerly like the ring rather
        # than deferred with the fetcher. `None` when retrying is switched
        # off, which is the absent-collaborator wiring robots enforcement
        # uses: a node that does not retry has no retry machinery at all,
        # rather than machinery that declines every failure.
        self._fetch_retry_policy: ExponentialBackoffRetryPolicy | None = (
            ExponentialBackoffRetryPolicy(config.retry) if config.retry.enabled else None
        )
        self._scheduler_service = SchedulerService(
            self._frontier,
            self._politeness,
            lookahead=config.rate_limiter.dispatch_lookahead,
            events=self._event_dispatcher,
        )
        self._routing_service = RoutingService(
            self._ownership_resolver,
            self._scheduler_service,
            self._local_node_id,
            events=self._event_dispatcher,
        )

        # Transport idempotency is pure in-memory state, so unlike the client
        # and server it costs nothing to build eagerly.
        self._envelope_serializer = EnvelopeSerializer()
        self._envelope_registry = BoundedEnvelopeRegistry(config.forwarding.seen_envelope_capacity)

        # Like Redis, the HTTP session is a resource acquisition and is
        # deferred until something actually fetches.
        self._http: HttpSessionProvider | None = None
        self._fetcher: AiohttpFetcher | None = None

        # Robots enforcement is deferred with the fetcher it needs. A node
        # that never crawls never builds one, and — because it holds only a
        # cache of what hosts published — one that is switched off leaves no
        # permissive stand-in behind: the crawl service is handed `None` and
        # has no robots machinery at all.
        self._robots_policy: CachingRobotsPolicy | None = None

        # The forwarding client opens a pool and the server binds a socket,
        # so both wait until something actually forwards. A node that only
        # crawls what it owns never opens either.
        self._forwarding_client: ForwardingClient | None = None
        self._forwarding_service: ForwardingService | None = None
        self._forwarding_server: ForwardingServer | None = None

        # Fingerprinting is pure arithmetic with no I/O, so it is built
        # eagerly like the ring: a wiring mistake should surface at startup,
        # not on the first discovered URL.
        self._url_fingerprinter = Sha256UrlFingerprinter()

        # The observation layer: a publisher, a monitor, and the two loops
        # that drive them. All deferred, because each needs the store.
        self._heartbeat_publisher: HeartbeatPublisher | None = None
        self._heartbeat_scheduler: HeartbeatScheduler | None = None
        self._membership_monitor: MembershipMonitor | None = None
        self._membership_scheduler: HeartbeatScheduler | None = None

        # Failure detection is pure arithmetic over observations, and the
        # rebuilder only touches the in-memory ring, so all three are built
        # eagerly: a mis-wired threshold should fail at startup rather than
        # on the first node that goes quiet. The coordinator waits, because
        # it needs the monitor and the monitor needs the store.
        # The liveness timeout comes from the heartbeat section rather than
        # the failure section: it is the same "how long is silence tolerated"
        # figure the previous milestone configured and reserved, and having
        # two of them would be two answers to one question.
        self._failure_policy = FailurePolicy(
            config.failure_detection,
            liveness_timeout_seconds=config.heartbeat.liveness_timeout_seconds,
            clock=system_clock,
        )
        self._failure_detector = FailureDetector(
            self._failure_policy, clock=system_clock, events=self._event_dispatcher
        )
        self._ownership_rebuilder = OwnershipRebuilder(
            self._ownership_service,
            self._local_node_id,
            clock=system_clock,
            events=self._event_dispatcher,
        )
        self._recovery_coordinator: RecoveryCoordinator | None = None

        # The operational surface. Deferred like every other resource:
        # building it binds no socket, and a process that only validates
        # configuration should never open a port to say so.
        self._health_monitor: HealthMonitor | None = None
        self._metrics_collector: MetricsCollector | None = None
        self._operational_server: OperationalServer | None = None

        # The crawl loop and the service it drives. Both deferred, because the
        # service needs deduplication and deduplication needs the store: a
        # process that only validates configuration must not open a pool in
        # order to have a crawler it never runs.
        self._crawler_service: CrawlerService | None = None
        self._crawl_loop: CrawlLoop | None = None

        self._redis: RedisConnectionProvider | None = redis_provider
        self._owns_redis = redis_provider is None
        self._bloom_repository: RedisBloomRepository | None = None
        self._deduplication_service: DeduplicationService | None = None
        self._heartbeat_repository: RedisHeartbeatRepository | None = None
        self._rate_repository: RedisRateRepository | None = None
        self._ring_membership_repository: RedisOwnershipRepository | None = None

    @property
    def config(self) -> ApplicationConfig:
        """The fully-resolved, validated application configuration."""
        return self._config

    @property
    def hash_ring(self) -> ConsistentHashRing:
        """The consistent-hash ring backing domain ownership."""
        return self._hash_ring

    @property
    def ownership_resolver(self) -> HashRingOwnershipResolver:
        """Resolver answering domain-ownership questions against the ring."""
        return self._ownership_resolver

    @property
    def ownership_service(self) -> OwnershipService:
        """Application service for membership and ownership operations."""
        return self._ownership_service

    @property
    def local_node_id(self) -> NodeID:
        """Identity of this node, as a domain value object."""
        return self._local_node_id

    @property
    def frontier(self) -> Frontier:
        """The URL frontier this node dispatches from.

        Typed as the **port**, not as either implementation. Everything that
        reads a frontier — the scheduler, the metrics collector, the health
        monitor, the shutdown report — asks it the same questions whether or
        not its contents are journalled, and typing this concretely is how a
        caller would come to depend on which one it got.
        """
        return self._frontier

    def durable_frontier_if_enabled(self) -> DurableFrontier | None:
        """Return the frontier's journal wrapper, or ``None`` when in-memory.

        For the observability surface and the startup path, which need to
        report on durability *when there is any* without either of them
        having to ask the configuration a second time and hope it agrees with
        what was built.
        """
        return self._frontier if isinstance(self._frontier, DurableFrontier) else None

    @property
    def event_dispatcher(self) -> InlineEventDispatcher | QueuedEventDispatcher | None:
        """The event dispatcher, or ``None`` when eventing is disabled.

        The concrete union rather than a port, deliberately: the callers of
        this accessor are the observability surface, which reads counters the
        port does not promise, and the shutdown path, which closes what was
        built. The *services* never see this — they were handed the same
        object typed as ``EventPublisher`` at construction, which is the port
        and the whole of what they may know.
        """
        return self._event_dispatcher

    def metrics_subscriber_if_enabled(self) -> MetricsSubscriber | None:
        """Return the per-event-type counter, or ``None`` if it is not running."""
        return self._metrics_subscriber

    def diagnostics_subscriber_if_enabled(self) -> DiagnosticsSubscriber | None:
        """Return the flight recorder, or ``None`` if it is not running."""
        return self._diagnostics_subscriber

    @property
    def rate_policy(self) -> RatePolicy:
        """Decides how fast each domain may be crawled.

        Annotated with the port, which is the whole point: swapping the
        constant policy for the adaptive one changed no line of the
        politeness controller, the scheduler, or the frontier, because none
        of them was ever given a name for the concrete type.
        """
        return self._rate_policy

    @property
    def adaptive_rate_policy(self) -> AdaptiveRatePolicy | None:
        """The adaptive policy, or ``None`` when adaptation is switched off.

        Deliberately narrower than :attr:`rate_policy` and deliberately
        nullable. Anything that merely *needs a rate* takes the port above;
        this exists for the handful of callers that want the learned state
        itself — a status surface, a benchmark — and they have to cope with
        the possibility that nothing is learning.
        """
        return self._rate_policy if isinstance(self._rate_policy, AdaptiveRatePolicy) else None

    @property
    def rate_feedback_processor(self) -> RateFeedbackProcessor:
        """Turns fetch outcomes into rate observations and delivers them.

        The one call a crawl loop makes per completed request. It reports the
        outcome *and* registers any ``Retry-After`` deadline, so honouring a
        site that asks to be left alone cannot be half-done by a caller that
        remembered one and forgot the other.
        """
        return self._rate_feedback_processor

    @property
    def politeness(self) -> PolitenessController:
        """Per-domain politeness gate applied before dispatch."""
        return self._politeness

    @property
    def fetch_retry_policy(self) -> ExponentialBackoffRetryPolicy | None:
        """Policy deciding retries, or ``None`` when retrying is switched off.

        Optional rather than always present, so the observability surface can
        report that a node does not retry without inferring it from a policy
        that answers no to everything.

        Named for what it retries, because ``retry_policy`` on this class
        already means the Redis command-retry policy and two accessors one
        word apart would be read wrong at least once.
        """
        return self._fetch_retry_policy

    @property
    def scheduler_service(self) -> SchedulerService:
        """Application service deciding which URL is dispatched next."""
        return self._scheduler_service

    @property
    def routing_service(self) -> RoutingService:
        """Application service routing URLs to their owning node."""
        return self._routing_service

    @property
    def retry_policy(self) -> RedisRetryPolicy:
        """Backoff bounds applied to transient Redis failures.

        Not to be confused with :attr:`fetch_retry_policy`, which decides
        whether a failed *page* is fetched again. See the note on the import.
        """
        return self._retry_policy

    @property
    def envelope_serializer(self) -> EnvelopeSerializer:
        """Wire codec shared by the forwarding client and server."""
        return self._envelope_serializer

    @property
    def envelope_registry(self) -> EnvelopeRegistry:
        """Records envelopes already admitted, so a redelivery is not requeued.

        Annotated with the port: nothing above infrastructure depends on the
        cache being an in-memory LRU rather than something else.
        """
        return self._envelope_registry

    @property
    def forwarding_client(self) -> ForwardingClient:
        """The peer HTTP client, created with its pool on first access."""
        if self._forwarding_client is None:
            self._forwarding_client = ForwardingClient.from_config(
                self._config.forwarding,
                self._config.crawler,
                self._local_node_id,
                serializer=self._envelope_serializer,
            )
        return self._forwarding_client

    @property
    def forwarding_transport(self) -> ForwardingTransport:
        """Carries envelopes to their owning node.

        Annotated with the port: nothing above infrastructure sees aiohttp,
        which is what would have to change for a queue-based transport.
        """
        return self.forwarding_client

    @property
    def forwarding_service(self) -> ForwardingService:
        """Application service for sending and admitting envelopes."""
        if self._forwarding_service is None:
            self._forwarding_service = ForwardingService(
                self.forwarding_transport,
                self._envelope_registry,
                self._scheduler_service,
                self._local_node_id,
                events=self._event_dispatcher,
            )
        return self._forwarding_service

    @property
    def forwarding_server(self) -> ForwardingServer:
        """The inbound enqueue endpoint, built on first access but not started.

        Building it binds nothing; :meth:`ForwardingServer.start` does. A
        process that never serves peers therefore never opens a socket.
        """
        if self._forwarding_server is None:
            self._forwarding_server = ForwardingServer(
                self.forwarding_service,
                self._config.forwarding,
                self._local_node_id,
                serializer=self._envelope_serializer,
            )
        return self._forwarding_server

    @property
    def http(self) -> HttpSessionProvider:
        """The HTTP session provider, created on first access."""
        if self._http is None:
            self._http = HttpSessionProvider.from_config(self._config.http, self._config.crawler)
        return self._http

    @property
    def fetcher(self) -> Fetcher:
        """Downloads URLs over HTTP.

        Annotated with the port: nothing above infrastructure sees aiohttp.
        """
        if self._fetcher is None:
            self._fetcher = AiohttpFetcher(self.http, self._config.http, clock=system_clock)
        return self._fetcher

    @property
    def parser(self) -> Parser:
        """Turns fetched bytes into discovered URLs.

        Annotated with the port: nothing above infrastructure sees
        BeautifulSoup.
        """
        return self._parser

    @property
    def robots_policy(self) -> RobotsPolicy:
        """Decides whether a dispatched URL may be fetched.

        Annotated with the port: the crawl service is handed a question it can
        ask, not a cache it could inspect.

        Given the **same** fetcher the crawl uses, which is the whole reason
        this is assembled here. A second HTTP client for ``robots.txt`` would
        mean a second set of timeouts, a second connection pool, and a second
        redirect limit — three settings to keep agreed with the ones an
        operator actually configured.
        """
        if self._robots_policy is None:
            self._robots_policy = CachingRobotsPolicy(
                self.fetcher,
                self._config.robots,
                self._config.crawler,
                clock=system_clock,
            )
        return self._robots_policy

    @property
    def canonical_policy(self) -> CanonicalPolicy:
        """Decides whether a page's canonical claim may be believed.

        Constructed fresh each time rather than cached, which is the one place
        this class deliberately does not memoise. The policy is stateless and
        holds nothing — no cache, no clock, no counters — so two instances are
        indistinguishable, and a cached reference would imply an identity that
        does not exist. Sharing it would also invite someone to reach for the
        instance in order to inspect something, and there is nothing to
        inspect.

        Annotated with the port, so nothing above infrastructure learns which
        rule is in force. What the rule *is* is not a deployment decision —
        see :class:`~crawler.core.interfaces.CanonicalPolicy` — but which
        object answers is still infrastructure's business.
        """
        return SameHostCanonicalPolicy()

    def robots_policy_if_built(self) -> CachingRobotsPolicy | None:
        """Return the robots policy, or ``None`` if it was never built.

        For the observability surface, which must be able to report that a node
        is not enforcing without building the enforcement to find out — and
        which needs the concrete type, since counters are what it reports and
        the port deliberately exposes none. See the note above the other
        ``*_if_built`` accessors.
        """
        return self._robots_policy

    @property
    def redis(self) -> RedisConnectionProvider:
        """The Redis connection provider, created on first access."""
        if self._redis is None:
            self._redis = RedisConnectionProvider.from_config(self._config.redis)
        return self._redis

    # The repository properties are annotated with their *ports*, not their
    # concrete types: everything above infrastructure consumes them through
    # the Protocol, and this is where that is enforced.

    @property
    def heartbeat_repository(self) -> HeartbeatRepository:
        """Liveness-signal storage."""
        if self._heartbeat_repository is None:
            self._heartbeat_repository = RedisHeartbeatRepository(
                self.redis,
                self._retry_policy,
                ttl_seconds=self._config.heartbeat.ttl_seconds,
            )
        return self._heartbeat_repository

    @property
    def rate_repository(self) -> RateRepository:
        """Per-domain token-bucket storage."""
        if self._rate_repository is None:
            self._rate_repository = RedisRateRepository(self.redis, self._retry_policy)
        return self._rate_repository

    @property
    def url_fingerprinter(self) -> Sha256UrlFingerprinter:
        """Derives the identity a URL is deduplicated under."""
        return self._url_fingerprinter

    @property
    def bloom_repository(self) -> BloomRepository:
        """Shared seen-URL filter storage.

        Every node is wired from the same ``CRAWLER_BLOOM_*`` settings, which
        is a deployment requirement rather than a suggestion: the sizing
        determines which bits a URL occupies, so nodes configured differently
        would write two incompatible layouts into one array.
        """
        if self._bloom_repository is None:
            self._bloom_repository = RedisBloomRepository.from_config(
                self.redis,
                self._retry_policy,
                self._config.bloom_filter,
                fingerprinter=self._url_fingerprinter,
            )
        return self._bloom_repository

    @property
    def deduplication_service(self) -> DeduplicationService:
        """Application service deciding whether a URL is newly discovered."""
        if self._deduplication_service is None:
            # The same fingerprinter object the repository was given: the
            # repository fingerprints to place bits and the service to report
            # the identity, and two instances would be two answers.
            self._deduplication_service = DeduplicationService(
                self.bloom_repository,
                self._url_fingerprinter,
                clock=system_clock,
                events=self._event_dispatcher,
            )
        return self._deduplication_service

    @property
    def crawler_service(self) -> CrawlerService:
        """Application service running one crawl iteration, built on demand.

        Handed the *same* scheduler, router, and forwarding service every
        other path uses. That is the point of assembling it here: a second
        router would resolve ownership against a second ring, and a second
        scheduler would dispatch from a frontier nothing else fills.

        The forwarding service is passed only when peers are configured.
        Reading :attr:`forwarding_service` unconditionally would open a
        connection pool on a single-node deployment that will never forward
        anything, and the service treats its absence as "this node crawls only
        what it owns" rather than as an error.

        The robots policy is passed only when enforcement is enabled, on the
        same principle: switching it off should leave the node without the
        machinery, not with machinery that answers yes to everything. The
        retry and canonical policies follow the same rule — and for the
        canonical policy the principle is load-bearing rather than tidy, since
        a policy object that could be swapped for a permissive one would be a
        security boundary with a seam in it.
        """
        if self._crawler_service is None:
            robots = self.robots_policy if self._config.robots.enabled else None
            self._crawler_service = CrawlerService(
                self._scheduler_service,
                self.fetcher,
                self._parser,
                self.deduplication_service,
                self._routing_service,
                self._config.crawler,
                forwarding=self.forwarding_service if self._config.forwarding.peers else None,
                # The processor satisfies `RateFeedbackReporter` structurally,
                # so neither names the other's type.
                rate_feedback=self._rate_feedback_processor,
                robots=robots,
                # The politeness controller satisfies `CrawlDelaySink`
                # structurally too. Passed only alongside a robots policy,
                # since nothing else produces a crawl delay and a sink with no
                # source would be wiring that does nothing.
                crawl_delay=self._politeness if robots is not None else None,
                canonical=self.canonical_policy if self._config.canonical.enabled else None,
                retry=self._fetch_retry_policy,
                # And `RetryBackoffSink` structurally as well — the fourth
                # thing the controller answers to without naming any of them.
                # Passed only alongside a policy, since nothing else produces
                # a backoff.
                retry_backoff=(self._politeness if self._fetch_retry_policy is not None else None),
                events=self._event_dispatcher,
                clock=system_clock,
            )
        return self._crawler_service

    @property
    def crawl_loop(self) -> CrawlLoop:
        """Loop driving the crawl, built but not started.

        Building it starts nothing; :meth:`CrawlLoop.start` does. A process
        that only validates configuration never creates a worker.

        Concurrency comes from ``max_concurrent_fetches`` because an iteration
        *is* one fetch plus the work either side of it, and the wakeup source
        is the scheduler's own — the loop waits on the instant politeness
        computes rather than inventing a poll interval of its own.
        """
        if self._crawl_loop is None:
            self._crawl_loop = CrawlLoop(
                self.crawler_service.crawl_once,
                concurrency=self._config.crawler.max_concurrent_fetches,
                next_wakeup=self._scheduler_service.next_wakeup,
                clock=system_clock,
            )
        return self._crawl_loop

    def crawl_loop_if_built(self) -> CrawlLoop | None:
        """Return the crawl loop, or ``None`` if it was never built.

        For the observability surface, which must be able to report that a
        node is not crawling without building a crawler to find out. See the
        note above the other ``*_if_built`` accessors.
        """
        return self._crawl_loop

    def request_crawl_stop(self) -> None:
        """Ask the crawl loop to stop taking new work, if one is running.

        Distinct from stopping it: workers finish the pages they are on. A
        no-op on a node that never started crawling, so a shutdown path may
        call it unconditionally.
        """
        if self._crawl_loop is not None:
            self._crawl_loop.request_stop()

    def crawl_in_flight(self) -> int:
        """Return how many crawl iterations are running right now.

        Zero when nothing is crawling — which covers a node that coordinates
        only, and every one-shot CLI invocation. Never builds a loop to
        answer, for the same reason the ``*_if_built`` accessors exist.
        """
        if self._crawl_loop is None:
            return 0
        return self._crawl_loop.in_flight()

    @property
    def heartbeat_publisher(self) -> HeartbeatPublisher:
        """Application service announcing this node to the cluster."""
        if self._heartbeat_publisher is None:
            self._heartbeat_publisher = HeartbeatPublisher(
                self.heartbeat_repository,
                self._local_node_id,
                version=__version__,
                clock=system_clock,
                events=self._event_dispatcher,
            )
        return self._heartbeat_publisher

    @property
    def membership_monitor(self) -> MembershipMonitor:
        """Application service observing which nodes are publishing."""
        if self._membership_monitor is None:
            self._membership_monitor = MembershipMonitor(
                self.heartbeat_repository, clock=system_clock, events=self._event_dispatcher
            )
        return self._membership_monitor

    @property
    def heartbeat_scheduler(self) -> HeartbeatScheduler:
        """Loop publishing this node's heartbeat, built but not started.

        Building it starts nothing; :meth:`HeartbeatScheduler.start` does. A
        process that only validates configuration never creates a task.
        """
        if self._heartbeat_scheduler is None:
            self._heartbeat_scheduler = HeartbeatScheduler(
                self._config.heartbeat.interval_seconds,
                self.heartbeat_publisher.publish,
                name="heartbeat",
                clock=system_clock,
            )
        return self._heartbeat_scheduler

    @property
    def failure_policy(self) -> FailurePolicy:
        """Thresholds deciding when a peer stops counting as available."""
        return self._failure_policy

    @property
    def failure_detector(self) -> FailureDetector:
        """Turns the stream of observations into availability verdicts."""
        return self._failure_detector

    @property
    def ownership_rebuilder(self) -> OwnershipRebuilder:
        """Reconstructs the ring from the nodes that should hold domains.

        Given the *same* :class:`OwnershipService` the router resolves
        through, so a rebuild changes routing decisions immediately and
        without routing being notified. Two ownership services would be two
        rings and two answers.
        """
        return self._ownership_rebuilder

    @property
    def recovery_coordinator(self) -> RecoveryCoordinator:
        """Runs observe → detect → rebuild, built on first access."""
        if self._recovery_coordinator is None:
            self._recovery_coordinator = RecoveryCoordinator(
                self.membership_monitor,
                self._failure_detector,
                self._ownership_rebuilder,
                domains=self._recovery_domains,
            )
        return self._recovery_coordinator

    @property
    def membership_scheduler(self) -> HeartbeatScheduler:
        """Loop observing cluster membership, built but not started.

        Its task is the recovery coordinator, not the monitor directly. The
        coordinator observes as its first step, so there is still exactly one
        observation per tick — which is what the detector's "consecutive
        observations" thresholds are counted in. Pointing this loop at the
        monitor *and* running recovery on a second loop would observe twice
        per interval and reach every verdict at half the configured patience.

        With failure detection disabled the coordinator still observes and
        still records its conclusions; it simply does not rebuild the ring.
        So this wiring is the same either way, and turning detection off
        leaves the observation behaviour of the previous milestone exactly
        as it was.
        """
        if self._membership_scheduler is None:
            self._membership_scheduler = HeartbeatScheduler(
                self._config.heartbeat.monitor_interval_seconds,
                self.recovery_coordinator.run_once,
                name="membership",
                clock=system_clock,
            )
        return self._membership_scheduler

    # The `*_if_built` accessors exist for one reason: an observability
    # surface must be able to ask whether a deferred subsystem was ever
    # created without creating it. Reading `forwarding_service` to report a
    # counter would open a connection pool, which would make scraping metrics
    # a way to acquire resources — and would have a node's first scrape
    # change what the node is doing.

    def forwarding_service_if_built(self) -> ForwardingService | None:
        """Return the forwarding service, or ``None`` if it was never built."""
        return self._forwarding_service

    def forwarding_server_if_built(self) -> ForwardingServer | None:
        """Return the inbound endpoint, or ``None`` if it was never built."""
        return self._forwarding_server

    def heartbeat_publisher_if_built(self) -> HeartbeatPublisher | None:
        """Return the heartbeat publisher, or ``None`` if it was never built."""
        return self._heartbeat_publisher

    @property
    def health_monitor(self) -> HealthMonitor:
        """Answers whether this node is working and whether it is ready."""
        if self._health_monitor is None:
            self._health_monitor = HealthMonitor(self, clock=system_clock)
        return self._health_monitor

    @property
    def metrics_collector(self) -> MetricsCollector:
        """Gathers operational metrics from state the node already keeps."""
        if self._metrics_collector is None:
            self._metrics_collector = MetricsCollector(self, clock=system_clock)
        return self._metrics_collector

    @property
    def operational_server(self) -> OperationalServer:
        """Serves ``/health``, ``/ready``, and ``/metrics``, built but not started.

        Building it binds nothing; :meth:`OperationalServer.start` does. A
        process that only validates configuration never opens the port.
        """
        if self._operational_server is None:
            self._operational_server = OperationalServer(
                self.health_monitor,
                self.metrics_collector,
                node_id=self._config.crawler.node_id,
                host=self._config.observability.listen_host,
                port=self._config.observability.listen_port,
            )
        return self._operational_server

    def running_schedulers(self) -> tuple[tuple[str, HeartbeatScheduler], ...]:
        """Return the background loops currently running, with their names.

        Reports only the loops that were actually started, and never builds
        one to answer. A shutdown asking what to stop must not create a
        scheduler in order to discover it has nothing to stop.
        """
        candidates = (
            ("heartbeat", self._heartbeat_scheduler),
            ("membership", self._membership_scheduler),
        )
        return tuple(
            (name, scheduler)
            for name, scheduler in candidates
            if scheduler is not None and scheduler.running
        )

    async def close_inbound(self) -> None:
        """Stop accepting peer work, leaving everything else running.

        Separated from :meth:`aclose` because an orderly stop needs the two
        at different moments: inbound closes early so nothing new arrives,
        while the outbound client and the store stay up until the phases that
        drain and flush have finished with them.

        A no-op when nothing is listening, so it is safe on a node that never
        served peers.
        """
        if self._forwarding_server is not None:
            await self._forwarding_server.aclose()
            self._forwarding_server = None

    async def withdraw_heartbeat(self) -> bool:
        """Remove this node's heartbeat, announcing a clean departure.

        Returns:
            Whether there was a heartbeat to remove. ``False`` on a node that
            never published one — a CLI invocation, or a process that failed
            before starting its loops — which is not an error and is reported
            rather than raised.

        Raises:
            PersistenceError: If the store could not be reached. Allowed to
                propagate so the shutdown report records that the departure
                was *not* announced; swallowing it would leave an operator
                believing peers had been told when they had not.
        """
        if self._heartbeat_publisher is None:
            return False
        await self.heartbeat_repository.delete_heartbeat(self._local_node_id)
        return True

    async def start_cluster_observation(self) -> None:
        """Begin publishing heartbeats, observing membership, and recovering.

        Observation is opt-in rather than automatic: a CLI that validates
        configuration, a test, or a one-shot tool has no business announcing
        itself to the cluster, and a node that starts these loops is making a
        claim about being part of it.

        **The first heartbeat and the first observation happen here, awaited,
        before either loop is started.** Starting the loops only would return
        with the ring still empty — the schedulers run their first tick
        immediately, but immediately means "as soon as the event loop gets
        round to it", and the caller's next act is to seed. On a cold cluster
        that race is real and it is lost about as often as it is won: the seed
        reaches ownership resolution before this node has registered itself,
        fails with an empty ring, and is dropped. Nothing re-seeds afterwards,
        so a node started with seeds against a fresh Redis crawls nothing at
        all, forever, while reporting itself healthy.

        Publishing before observing is the order that matters: a node that
        observed first would not find its own heartbeat and would build a ring
        without itself in it.

        The loops each run once more when they start, so this costs one extra
        heartbeat and one extra observation at t=0. That is deliberate and
        cheap. It is *one* duplicate at startup rather than one per interval,
        which is the thing :attr:`membership_scheduler` warns against — the
        detector's thresholds count consecutive observations, and doubling
        their rate would halve its patience for the life of the process.
        """
        await self.heartbeat_publisher.publish()
        await self.recovery_coordinator.run_once()
        await self.heartbeat_scheduler.start()
        await self.membership_scheduler.start()

    async def submit_seeds(self) -> int:
        """Admit the configured seed URLs and return how many were placed.

        Called before the loop starts, so a node begins with work rather than
        with an empty frontier it polls. Every seed goes through routing, so a
        cluster whose nodes share one seed list still crawls each seed exactly
        once — the node that owns it queues it and the others hand it over.

        A seed that cannot be placed is logged and skipped rather than
        stopping startup. One unreachable peer or one malformed URL in a list
        of fifty is not a reason to refuse to crawl the other forty-nine, and
        the count returned says plainly how many made it.
        """
        seeds = self._config.crawler.seed_urls
        if not seeds:
            return 0
        placed = 0
        for raw in seeds:
            try:
                if await self.crawler_service.seed(URL(raw)):
                    placed += 1
            except CrawlerError as error:
                _logger.warning(
                    "seed url could not be admitted",
                    extra={
                        "url": raw,
                        "error": type(error).__name__,
                        "detail": error.message,
                    },
                )
        _logger.info(
            "seed urls submitted",
            extra={"configured": len(seeds), "placed": placed},
        )
        return placed

    async def recover_frontier(self) -> RecoveryResult | None:
        """Restore journalled work into the frontier, if durability is on.

        Returns ``None`` on a node with an in-memory frontier, which has
        nothing to recover and is not an error.

        Raises:
            PersistenceError: If the journal cannot be read. Deliberately not
                caught: a node configured to be durable that cannot read its
                own queue would start with an empty frontier and crawl as if
                the previous run had never happened, which is precisely the
                loss durability exists to prevent. Failing to start is louder
                and cheaper to diagnose.
        """
        durable = self.durable_frontier_if_enabled()
        if durable is None:
            return None
        return await durable.recover()

    async def start_crawling(self) -> int:
        """Recover journalled work, submit the seeds, and start the crawl loop.

        Opt-in, like cluster observation: a node that starts this is claiming
        to be crawling, and a CLI that validates configuration has no business
        making that claim.

        Recovery runs **before** seeding, so restored work keeps its place
        ahead of URLs this run adds — a restart resumes where it left off
        rather than putting a fresh seed list in front of a queue that was
        already deep.

        Returns:
            How many seeds were placed. Zero is normal — a node whose seeds
            all belong to peers, one deliberately configured with none, or one
            that recovered a full queue and needs no new starting points.
        """
        await self.recover_frontier()
        placed = await self.submit_seeds()
        await self.crawl_loop.start()
        return placed

    async def start_operational_endpoint(self) -> None:
        """Begin serving health, readiness, and metrics.

        Separate from :meth:`start_cluster_observation` and started *before*
        it, deliberately. A node that is still coming up should already be
        answering probes — that is precisely the window in which readiness
        reports "not yet", and an orchestrator that cannot ask has to guess.

        A no-op when the endpoint is disabled, so a one-shot command need not
        care whether it exists.
        """
        if not self._config.observability.enabled:
            return
        await self.operational_server.start()

    @property
    def ring_membership_repository(self) -> RingMembershipRepository:
        """Cluster-membership storage."""
        if self._ring_membership_repository is None:
            self._ring_membership_repository = RedisOwnershipRepository(
                self.redis, self._retry_policy
            )
        return self._ring_membership_repository

    async def health_check(self) -> bool:
        """Return whether the coordination store is reachable."""
        return await self.redis.health_check()

    async def aclose(self) -> None:
        """Release every resource the root owns.

        Idempotent, and a no-op for resources that were never acquired.

        The server is stopped before the client: a node should finish
        answering the envelopes already in flight before it gives up the
        ability to say so, and closing the outbound pool first would leave
        those handlers unable to complete.
        """
        # The crawl loop stops before anything it touches. Its workers hold
        # the HTTP session, the frontier, and the store all at once, so a
        # worker still fetching when the pool closed would report a failure
        # caused by the shutdown itself.
        if self._crawl_loop is not None:
            await self._crawl_loop.aclose()
        # The observation loops stop next: they hold the store, and a tick
        # landing after the pool closed would report a failure caused by the
        # shutdown itself.
        if self._heartbeat_scheduler is not None:
            await self._heartbeat_scheduler.aclose()
        if self._membership_scheduler is not None:
            await self._membership_scheduler.aclose()
        if self._forwarding_server is not None:
            await self._forwarding_server.aclose()
        if self._forwarding_client is not None:
            await self._forwarding_client.aclose()
        # The event dispatcher closes after everything that publishes into it
        # — the crawl loop, both observation loops, and the forwarding server
        # are all stopped above — and before the operational endpoint, so a
        # queued backlog is delivered and the final scrape can still read the
        # subscribers' totals. Inline dispatch makes this a no-op.
        if self._event_dispatcher is not None:
            await self._event_dispatcher.aclose()
        if self._http is not None:
            await self._http.aclose()
        # Only a pool this root opened is a pool this root may close. An
        # injected one belongs to its caller, and closing it here would take
        # the client out from under whoever is still using it.
        if self._redis is not None and self._owns_redis:
            await self._redis.aclose()
        # The frontier journal closes after the crawl loop that writes to it
        # and before the endpoint that reports on it. Queued rows are left in
        # the file on purpose: recovering them is the whole point, so a stop
        # closes the handle and forgets nothing.
        durable = self.durable_frontier_if_enabled()
        if durable is not None:
            await durable.aclose()
        # The operational endpoint goes last, on purpose: it reports on
        # everything above it, and a monitoring surface that disappeared
        # first would make every orderly stop look like a crash from outside.
        if self._operational_server is not None:
            await self._operational_server.aclose()
            self._operational_server = None

    async def __aenter__(self) -> "CompositionRoot":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


def build_composition_root(
    source: ConfigSource | None = None,
    *,
    provider: ConfigurationProvider | None = None,
    recovery_domains: DomainSource | None = None,
    redis_provider: RedisConnectionProvider | None = None,
    extra_seeds: Sequence[str] = (),
) -> CompositionRoot:
    """Bootstrap the application: load configuration and configure logging.

    Args:
        source: Raw configuration source, used to build the default
            :class:`ConfigLoader`. Defaults to process environment variables.
            Ignored when ``provider`` is given.
        provider: A ready :class:`ConfigurationProvider`. Supplying one
            replaces environment loading wholesale — for a file-backed or
            secret-store-backed provider, say.
        recovery_domains: Supplies the domains a ring rebuild measures
            reassignment over. See :class:`CompositionRoot` for why it is not
            derived from anything this milestone already holds.
        redis_provider: A ready connection provider the root will use rather
            than build, and will not close. See :class:`CompositionRoot`.
        extra_seeds: Seed URLs supplied outside the configuration source —
            in practice ``crawler crawl --seed``. Merged into the loaded
            configuration rather than kept beside it, so that the config
            section stays the single answer to "what does this node start
            from" and every surface that reports it, ``crawler validate``
            included, sees what the node will actually do.

    Returns:
        A ready :class:`CompositionRoot`.

    Raises:
        ConfigurationError: If configuration is missing or invalid.
    """
    configuration: ConfigurationProvider = (
        provider
        if provider is not None
        else ConfigLoader(source if source is not None else EnvironmentConfigSource())
    )
    config = _with_seeds(configuration.load(), extra_seeds)
    configure_logging(config.logging)
    return CompositionRoot(config, recovery_domains=recovery_domains, redis_provider=redis_provider)


def _with_seeds(config: ApplicationConfig, extra: Sequence[str]) -> ApplicationConfig:
    """Return ``config`` with ``extra`` appended to its seed URLs.

    Configured seeds keep their position and duplicates are dropped, so
    naming one URL both in the environment and on the command line queues it
    once. Returns the original object when there is nothing to add, which
    keeps the common path free of a needless copy.
    """
    if not extra:
        return config
    seeds = list(config.crawler.seed_urls)
    for seed in extra:
        candidate = seed.strip()
        if candidate and candidate not in seeds:
            seeds.append(candidate)
    return replace(config, crawler=replace(config.crawler, seed_urls=tuple(seeds)))
