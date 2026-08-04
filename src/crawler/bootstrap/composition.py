"""Composition root.

Dependency injection in this project is plain constructor injection — no
container library, no service locator. All wiring decisions live here and
nowhere else: this is the only module that instantiates adapters and hands
them to the application services.
"""

from typing import final

from crawler import __version__
from crawler.application.services import (
    DeduplicationService,
    ForwardingService,
    HeartbeatPublisher,
    MembershipMonitor,
    OwnershipService,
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
from crawler.core.interfaces import (
    BloomRepository,
    ConfigurationProvider,
    EnvelopeRegistry,
    Fetcher,
    ForwardingTransport,
    HeartbeatRepository,
    Parser,
    RatePolicy,
    RateRepository,
    RingMembershipRepository,
)
from crawler.core.logging import configure_logging
from crawler.core.value_objects import NodeID
from crawler.infrastructure.hashing import (
    ConsistentHashRing,
    HashRingOwnershipResolver,
    Sha256UrlFingerprinter,
)
from crawler.infrastructure.http import (
    AiohttpFetcher,
    BeautifulSoupParser,
    HttpSessionProvider,
)
from crawler.infrastructure.network import (
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
    ForwardingServer,
)
from crawler.infrastructure.persistence import (
    RedisBloomRepository,
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RedisOwnershipRepository,
    RedisRateRepository,
    RetryPolicy,
)
from crawler.infrastructure.scheduling import (
    ConstantRatePolicy,
    HeartbeatScheduler,
    LocalFrontier,
    PolitenessController,
)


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
        "_deduplication_service",
        "_envelope_registry",
        "_envelope_serializer",
        "_fetcher",
        "_forwarding_client",
        "_forwarding_server",
        "_forwarding_service",
        "_frontier",
        "_hash_ring",
        "_heartbeat_publisher",
        "_heartbeat_repository",
        "_heartbeat_scheduler",
        "_http",
        "_local_node_id",
        "_membership_monitor",
        "_membership_scheduler",
        "_ownership_resolver",
        "_ownership_service",
        "_parser",
        "_politeness",
        "_rate_policy",
        "_rate_repository",
        "_redis",
        "_retry_policy",
        "_ring_membership_repository",
        "_routing_service",
        "_scheduler_service",
        "_url_fingerprinter",
    )

    def __init__(self, config: ApplicationConfig) -> None:
        self._config = config
        # One ring instance, shared by the resolver and the service: ownership
        # answers must reflect registrations made through the service.
        self._hash_ring = ConsistentHashRing(
            virtual_nodes_per_node=config.hash_ring.virtual_nodes_per_node
        )
        # Parsing needs no I/O, so unlike the fetcher it is built eagerly.
        self._parser = BeautifulSoupParser()
        self._ownership_resolver = HashRingOwnershipResolver(self._hash_ring)
        self._ownership_service = OwnershipService(self._hash_ring, self._ownership_resolver)
        self._retry_policy = RetryPolicy.from_config(config.redis)

        # The URL execution pipeline: router -> scheduler -> frontier. The
        # router needs this node's identity to tell local from remote, so the
        # configured node id is converted to its value object exactly here —
        # configuration stays primitives, the domain gets a NodeID.
        self._local_node_id = NodeID(config.crawler.node_id)
        self._frontier = LocalFrontier(config.frontier, clock=system_clock)
        self._rate_policy = ConstantRatePolicy.from_config(config.rate_limiter)
        self._politeness = PolitenessController(
            config.rate_limiter, clock=system_clock, rate_policy=self._rate_policy
        )
        self._scheduler_service = SchedulerService(
            self._frontier,
            self._politeness,
            lookahead=config.rate_limiter.dispatch_lookahead,
        )
        self._routing_service = RoutingService(
            self._ownership_resolver, self._scheduler_service, self._local_node_id
        )

        # Transport idempotency is pure in-memory state, so unlike the client
        # and server it costs nothing to build eagerly.
        self._envelope_serializer = EnvelopeSerializer()
        self._envelope_registry = BoundedEnvelopeRegistry(config.forwarding.seen_envelope_capacity)

        # Like Redis, the HTTP session is a resource acquisition and is
        # deferred until something actually fetches.
        self._http: HttpSessionProvider | None = None
        self._fetcher: AiohttpFetcher | None = None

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

        self._redis: RedisConnectionProvider | None = None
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
    def frontier(self) -> LocalFrontier:
        """The local URL frontier this node dispatches from."""
        return self._frontier

    @property
    def rate_policy(self) -> RatePolicy:
        """Decides how fast each domain may be crawled.

        Annotated with the port: the adaptive policy replaces this
        implementation without anything downstream noticing.
        """
        return self._rate_policy

    @property
    def politeness(self) -> PolitenessController:
        """Per-domain politeness gate applied before dispatch."""
        return self._politeness

    @property
    def scheduler_service(self) -> SchedulerService:
        """Application service deciding which URL is dispatched next."""
        return self._scheduler_service

    @property
    def routing_service(self) -> RoutingService:
        """Application service routing URLs to their owning node."""
        return self._routing_service

    @property
    def retry_policy(self) -> RetryPolicy:
        """Backoff bounds applied to transient Redis failures."""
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
            )
        return self._deduplication_service

    @property
    def heartbeat_publisher(self) -> HeartbeatPublisher:
        """Application service announcing this node to the cluster."""
        if self._heartbeat_publisher is None:
            self._heartbeat_publisher = HeartbeatPublisher(
                self.heartbeat_repository,
                self._local_node_id,
                version=__version__,
                clock=system_clock,
            )
        return self._heartbeat_publisher

    @property
    def membership_monitor(self) -> MembershipMonitor:
        """Application service observing which nodes are publishing."""
        if self._membership_monitor is None:
            self._membership_monitor = MembershipMonitor(
                self.heartbeat_repository, clock=system_clock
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
    def membership_scheduler(self) -> HeartbeatScheduler:
        """Loop observing cluster membership, built but not started."""
        if self._membership_scheduler is None:
            self._membership_scheduler = HeartbeatScheduler(
                self._config.heartbeat.monitor_interval_seconds,
                self.membership_monitor.observe,
                name="membership",
                clock=system_clock,
            )
        return self._membership_scheduler

    async def start_cluster_observation(self) -> None:
        """Begin publishing heartbeats and observing membership.

        Observation is opt-in rather than automatic: a CLI that validates
        configuration, a test, or a one-shot tool has no business announcing
        itself to the cluster, and a node that starts these loops is making a
        claim about being part of it.
        """
        await self.heartbeat_scheduler.start()
        await self.membership_scheduler.start()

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
        # The observation loops stop first: they hold the store, and a tick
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
        if self._http is not None:
            await self._http.aclose()
        if self._redis is not None:
            await self._redis.aclose()

    async def __aenter__(self) -> "CompositionRoot":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


def build_composition_root(
    source: ConfigSource | None = None,
    *,
    provider: ConfigurationProvider | None = None,
) -> CompositionRoot:
    """Bootstrap the application: load configuration and configure logging.

    Args:
        source: Raw configuration source, used to build the default
            :class:`ConfigLoader`. Defaults to process environment variables.
            Ignored when ``provider`` is given.
        provider: A ready :class:`ConfigurationProvider`. Supplying one
            replaces environment loading wholesale — for a file-backed or
            secret-store-backed provider, say.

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
    config = configuration.load()
    configure_logging(config.logging)
    return CompositionRoot(config)
