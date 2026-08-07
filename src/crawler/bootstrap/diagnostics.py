"""Configuration diagnostics — what the node is running with, and what looks wrong.

The schema already rejects configuration that is *invalid*. This module is
about configuration that is valid and unwise: settings that contradict each
other, defaults left in place where a deployment needed a real value, and
combinations whose consequences are not obvious from either value alone.

None of it is enforced. Every finding here is a warning, because the schema
owns the line between "will not work" and "will work"; a diagnostics module
that could refuse a startup would be a second validator with different rules,
and the two would eventually disagree. What this does instead is say what an
experienced operator would say reading the environment over your shoulder.
"""

import time
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.config import ApplicationConfig
from crawler.core.domain import CheckStatus
from crawler.core.logging import get_logger
from crawler.core.models import (
    CheckReport,
    DiagnosticsReport,
    EffectiveConfiguration,
    OperationalCheck,
    build_report,
)
from crawler.infrastructure.http import product_token

_logger = get_logger(__name__)

#: Settings whose values are never printed. Reported by name so the output
#: says the secret is set without saying what it is.
_SECRET_SETTINGS: Final = frozenset({"password"})

#: The node identity a node has when nobody chose one. Two nodes sharing it
#: is the single most damaging misconfiguration available, so it is called
#: out by name.
_DEFAULT_NODE_ID: Final = "node-local"

#: Binding here exposes the enqueue endpoint on every interface.
_ALL_INTERFACES: Final = "0.0.0.0"

#: Below this, a host is asked for its ``robots.txt`` often enough that the
#: asking becomes part of the load the file exists to limit.
_SHORT_ROBOTS_TTL_SECONDS: Final = 60.0

#: Hosts that mean "this machine", for judging whether an unauthenticated
#: Redis connection is crossing a network.
_LOCAL_HOSTS: Final = frozenset({"localhost", "127.0.0.1", "::1"})


@final
class ConfigurationDiagnostics:
    """Reports the effective configuration and anything questionable in it.

    Two outputs, and the first is the more useful one. **The effective
    configuration** is every setting the node is actually running with, after
    the environment and the defaults have been merged — which is what an
    operator needs when a node is behaving unexpectedly, because the
    commonest configuration bug is a variable that was never read. A typo in
    a variable name is invisible in the environment and obvious here.

    **The findings** are the cross-setting checks no single section can make.
    A section validates its own invariants, so nothing here re-checks that a
    timeout is positive; what it checks is whether a timeout makes sense
    beside the interval it will be compared against.
    """

    __slots__ = ("_clock", "_config")

    def __init__(self, config: ApplicationConfig, *, clock: Clock | None = None) -> None:
        """Initialise diagnostics over a loaded configuration."""
        self._config = config
        self._clock = clock if clock is not None else system_clock

    def run(self) -> DiagnosticsReport:
        """Return the effective configuration and every finding."""
        started = time.perf_counter()
        checks = [
            *self._identity_findings(),
            *self._cluster_findings(),
            *self._store_findings(),
            *self._forwarding_findings(),
            *self._rate_findings(),
            *self._robots_findings(),
            *self._canonical_findings(),
            *self._eventing_findings(),
            *self._retry_findings(),
            *self._durability_findings(),
            *self._capacity_findings(),
        ]
        report = build_report(
            "configuration",
            checks,
            checked_at=self._clock(),
            duration_seconds=time.perf_counter() - started,
        )
        self._report(report)
        return DiagnosticsReport(report=report, configuration=self.effective_configuration())

    def effective_configuration(self) -> EffectiveConfiguration:
        """Return every setting, rendered, with secrets withheld."""
        sections: dict[str, dict[str, str]] = {}
        redacted: list[str] = []
        config = self._config
        for section_name, section in (
            ("crawler", config.crawler),
            ("heartbeat", config.heartbeat),
            ("failure_detection", config.failure_detection),
            ("redis", config.redis),
            ("bloom_filter", config.bloom_filter),
            ("hash_ring", config.hash_ring),
            ("http", config.http),
            ("frontier", config.frontier),
            ("robots", config.robots),
            ("canonical", config.canonical),
            ("eventing", config.eventing),
            ("retry", config.retry),
            ("rate_limiter", config.rate_limiter),
            ("forwarding", config.forwarding),
            ("observability", config.observability),
            ("logging", config.logging),
        ):
            rendered: dict[str, str] = {}
            for field_name in type(section).__dataclass_fields__:
                value = getattr(section, field_name)
                if field_name in _SECRET_SETTINGS:
                    qualified = f"{section_name}.{field_name}"
                    redacted.append(qualified)
                    rendered[field_name] = "<set>" if value else "<unset>"
                    continue
                rendered[field_name] = _render(value)
            sections[section_name] = rendered
        return EffectiveConfiguration(sections=sections, redacted=tuple(redacted))

    def _identity_findings(self) -> list[OperationalCheck]:
        """Check this node can be told apart from its peers."""
        node_id = self._config.crawler.node_id
        if node_id == _DEFAULT_NODE_ID:
            return [
                OperationalCheck(
                    name="node-identity",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"node_id is the default {_DEFAULT_NODE_ID!r}; two nodes sharing an "
                        "identity would overwrite each other's heartbeats and occupy the "
                        "same ring positions"
                    ),
                    critical=False,
                    remedy="set CRAWLER_NODE_ID to something unique per node",
                )
            ]
        return [
            OperationalCheck(
                name="node-identity",
                status=CheckStatus.PASSED,
                detail=f"node_id is {node_id!r}",
                critical=False,
            )
        ]

    def _cluster_findings(self) -> list[OperationalCheck]:
        """Check the liveness and failure-detection settings agree."""
        heartbeat = self._config.heartbeat
        failure = self._config.failure_detection
        findings: list[OperationalCheck] = []

        # Eviction needs both a run of observations and elapsed wall time, so
        # whichever takes longer is the one that actually decides. An
        # operator tuning the other is tuning something with no effect.
        observation_time = failure.unavailable_threshold * heartbeat.monitor_interval_seconds
        if observation_time < heartbeat.liveness_timeout_seconds:
            findings.append(
                OperationalCheck(
                    name="eviction-timing",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"{failure.unavailable_threshold} observations at "
                        f"{heartbeat.monitor_interval_seconds}s take {observation_time:.0f}s, "
                        f"below the {heartbeat.liveness_timeout_seconds:.0f}s liveness timeout; "
                        "the timeout is what will decide evictions, not the threshold"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD or lower "
                        "CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS so the two agree"
                    ),
                )
            )
        else:
            findings.append(
                OperationalCheck(
                    name="eviction-timing",
                    status=CheckStatus.PASSED,
                    detail=(
                        f"a silent node is evicted after ~{observation_time:.0f}s "
                        f"({failure.unavailable_threshold} observations)"
                    ),
                    critical=False,
                )
            )

        if heartbeat.ttl_seconds <= heartbeat.monitor_interval_seconds:
            findings.append(
                OperationalCheck(
                    name="heartbeat-visibility",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"heartbeat ttl {heartbeat.ttl_seconds}s is not longer than the "
                        f"{heartbeat.monitor_interval_seconds}s observation interval; a live "
                        "node's entry can expire between observations and read as absent"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_HEARTBEAT_TTL_SECONDS above "
                        "CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS"
                    ),
                )
            )

        if not failure.enabled:
            findings.append(
                OperationalCheck(
                    name="failure-detection",
                    status=CheckStatus.WARNED,
                    detail=(
                        "failure detection is disabled; nodes will be observed and reported "
                        "but never removed from the ring, so a dead node keeps its domains"
                    ),
                    critical=False,
                    remedy="set CRAWLER_FAILURE_DETECTION_ENABLED=true once the cluster is trusted",
                )
            )
        return findings

    def _store_findings(self) -> list[OperationalCheck]:
        """Check the coordination store settings suit the deployment."""
        redis = self._config.redis
        findings: list[OperationalCheck] = []
        remote = redis.host not in _LOCAL_HOSTS
        if remote and not redis.password:
            findings.append(
                OperationalCheck(
                    name="redis-authentication",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"redis at {redis.host} is not local and no password is set; "
                        "cluster coordination state would be readable by anything on that network"
                    ),
                    critical=False,
                    remedy="set CRAWLER_REDIS_PASSWORD, or restrict access at the network layer",
                )
            )
        else:
            findings.append(
                OperationalCheck(
                    name="redis-authentication",
                    status=CheckStatus.PASSED,
                    detail=(
                        "redis is local"
                        if not remote
                        else f"redis at {redis.host} is authenticated"
                    ),
                    critical=False,
                )
            )
        return findings

    def _forwarding_findings(self) -> list[OperationalCheck]:
        """Check the cross-node transport is configured coherently."""
        forwarding = self._config.forwarding
        node_id = self._config.crawler.node_id
        findings: list[OperationalCheck] = []

        if not forwarding.peers:
            findings.append(
                OperationalCheck(
                    name="forwarding-peers",
                    status=CheckStatus.WARNED,
                    detail=(
                        "no peers configured; URLs owned by other nodes cannot be delivered "
                        "and forwarding will fail permanently for every one of them"
                    ),
                    critical=False,
                    remedy=(
                        "set CRAWLER_FORWARDING_PEERS to 'node-id=base-url' entries for every "
                        "peer, or run a single-node cluster deliberately"
                    ),
                )
            )
        elif node_id in forwarding.peers:
            # Harmless — routing never forwards to the local node — but it
            # usually means the same peer list was pasted onto every node
            # without adjustment, which is worth knowing.
            findings.append(
                OperationalCheck(
                    name="forwarding-peers",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"the peer list includes this node ({node_id!r}); the entry is unused "
                        "because routing never forwards to itself"
                    ),
                    critical=False,
                    remedy="remove this node from CRAWLER_FORWARDING_PEERS, or ignore if intended",
                )
            )
        else:
            findings.append(
                OperationalCheck(
                    name="forwarding-peers",
                    status=CheckStatus.PASSED,
                    detail=f"{len(forwarding.peers)} peer(s) configured",
                    critical=False,
                )
            )

        if forwarding.listen_host == _ALL_INTERFACES:
            findings.append(
                OperationalCheck(
                    name="forwarding-exposure",
                    status=CheckStatus.WARNED,
                    detail=(
                        "the enqueue endpoint binds every interface; it accepts work from "
                        "anything that can reach it and performs no authentication"
                    ),
                    critical=False,
                    remedy=(
                        "bind a private interface, or place the port behind a network policy "
                        "that admits only peer nodes"
                    ),
                )
            )
        return findings

    def _rate_findings(self) -> list[OperationalCheck]:
        """Check the politeness and adaptive settings are coherent."""
        rate = self._config.rate_limiter
        findings: list[OperationalCheck] = []

        if not rate.adaptive:
            findings.append(
                OperationalCheck(
                    name="adaptive-rate",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"adaptation is off; every domain is crawled at "
                        f"{rate.default_requests_per_second} rps regardless of what it tolerates"
                    ),
                    critical=False,
                    remedy="set CRAWLER_RATE_ADAPTIVE=true unless the rate was agreed with a site",
                )
            )
        else:
            findings.append(
                OperationalCheck(
                    name="adaptive-rate",
                    status=CheckStatus.PASSED,
                    detail=(
                        f"adapting in [{rate.minimum_requests_per_second}, "
                        f"{rate.maximum_requests_per_second}] rps from a start of "
                        f"{rate.default_requests_per_second}"
                    ),
                    critical=False,
                )
            )

        # A burst far larger than the sustained rate lets a domain absorb a
        # long idle period and then spend it all at once, which is a spike a
        # site sees even though the average is correct.
        if rate.burst_capacity > rate.maximum_requests_per_second * 10:
            findings.append(
                OperationalCheck(
                    name="burst-capacity",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"burst capacity {rate.burst_capacity} is large beside a ceiling of "
                        f"{rate.maximum_requests_per_second} rps; an idle domain can spend the "
                        "whole burst at once and a site will see a spike"
                    ),
                    critical=False,
                    remedy="lower CRAWLER_RATE_BURST_CAPACITY towards a few seconds of the rate",
                )
            )

        if rate.latency_threshold_seconds >= self._config.http.total_timeout_seconds:
            findings.append(
                OperationalCheck(
                    name="latency-threshold",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"the {rate.latency_threshold_seconds}s slow-response threshold is at or "
                        f"above the {self._config.http.total_timeout_seconds}s request timeout, "
                        "so no successful response can ever be counted as slow"
                    ),
                    critical=False,
                    remedy="lower CRAWLER_RATE_LATENCY_THRESHOLD_SECONDS below the HTTP timeout",
                )
            )
        return findings

    def _canonical_findings(self) -> list[OperationalCheck]:
        """Report what canonical handling will do, in one line.

        There is only one setting and no way to configure it wrongly — the
        rule a claim is judged against is a security boundary rather than a
        dial — so this reports rather than warns. Switching it off loses
        coverage and risks nothing, which is the opposite of switching robots
        enforcement off, and the two are worded so an operator reading both
        can tell which is which.
        """
        if not self._config.canonical.enabled:
            return [
                OperationalCheck(
                    name="canonical",
                    status=CheckStatus.PASSED,
                    detail=(
                        "canonical URL claims are recorded and acted on nowhere; a page's "
                        "declared canonical form will not be crawled unless something links to it"
                    ),
                    critical=False,
                )
            ]
        return [
            OperationalCheck(
                name="canonical",
                status=CheckStatus.PASSED,
                detail=(
                    "canonical URL claims are honoured only when they name the host that made "
                    "them; a cross-host claim is refused and counted"
                ),
                critical=False,
            )
        ]

    def _robots_findings(self) -> list[OperationalCheck]:
        """Check the robots settings against what they will actually do."""
        robots = self._config.robots
        if not robots.enabled:
            # The one switch in this file whose *off* position is warned
            # about. Every other default is a trade an operator may take
            # either way; this one decides whether the crawler ignores hosts
            # that have said what they want, and an operator who did not mean
            # to should find out before the crawl does.
            return [
                OperationalCheck(
                    name="robots",
                    status=CheckStatus.WARNED,
                    detail=(
                        "robots.txt enforcement is disabled, so this node will fetch URLs that "
                        "hosts have asked crawlers not to"
                    ),
                    critical=False,
                    remedy=(
                        "unset CRAWLER_ROBOTS_ENABLED, or leave it false only when crawling "
                        "infrastructure you operate"
                    ),
                )
            ]

        findings = [
            OperationalCheck(
                name="robots",
                status=CheckStatus.PASSED,
                detail=(
                    f"robots.txt is obeyed as {self._agent_token()!r}, cached for "
                    f"{robots.ttl_seconds:,.0f}s across up to {robots.cache_size:,} origin(s); "
                    f"an unreachable robots.txt means {robots.on_unreachable}"
                ),
                critical=False,
            )
        ]
        if not robots.denies_when_unreachable:
            findings.append(
                OperationalCheck(
                    name="robots-on-unreachable",
                    status=CheckStatus.WARNED,
                    detail=(
                        "a host whose robots.txt cannot be retrieved will be crawled anyway; "
                        "RFC 9309 asks crawlers to assume a complete disallow instead"
                    ),
                    critical=False,
                    remedy=(
                        "set CRAWLER_ROBOTS_ON_UNREACHABLE=deny unless the hosts being crawled "
                        "are ones you operate"
                    ),
                )
            )
        if robots.ttl_seconds < _SHORT_ROBOTS_TTL_SECONDS:
            findings.append(
                OperationalCheck(
                    name="robots-ttl",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"rules are re-retrieved every {robots.ttl_seconds:,.0f}s, so a heavily "
                        "crawled host is asked for its robots.txt far more often than it expects"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_ROBOTS_TTL_SECONDS towards an hour; lower it only to "
                        "recover faster from an unreachable robots.txt"
                    ),
                )
            )
        return findings

    def _agent_token(self) -> str:
        """Return the name a robots.txt group would address this crawler by."""
        return product_token(self._config.crawler.user_agent)

    def _eventing_findings(self) -> list[OperationalCheck]:
        """Check the eventing settings against what they will actually do."""
        eventing = self._config.eventing
        if not eventing.enabled:
            # Reported, not warned about: events remain fully present as log
            # records, so nothing is lost but the subscriber machinery, and a
            # deployment may reasonably decline it.
            return [
                OperationalCheck(
                    name="eventing",
                    status=CheckStatus.PASSED,
                    detail=(
                        "event dispatch is disabled; events exist only as log records, and "
                        "the event metrics and flight recorder will be absent"
                    ),
                    critical=False,
                )
            ]
        if not eventing.any_subscriber:
            # The one genuinely questionable combination: machinery running
            # and delivering to nobody. Every publish is counted and carried
            # for an audience of zero.
            return [
                OperationalCheck(
                    name="eventing",
                    status=CheckStatus.WARNED,
                    detail=(
                        "event dispatch is enabled but every subscriber is disabled, so "
                        "events are dispatched to nobody and the work is pure overhead"
                    ),
                    critical=False,
                    remedy=(
                        "enable at least one CRAWLER_EVENTS_* subscriber, or set "
                        "CRAWLER_EVENTS_ENABLED=false to remove the machinery too"
                    ),
                )
            ]
        mode = "queued" if eventing.asynchronous else "inline"
        detail = f"events are dispatched {mode} to the enabled subscribers"
        if eventing.asynchronous:
            detail += (
                f"; the queue holds {eventing.queue_capacity:,} event(s) and drops "
                "the newest past that"
            )
        return [
            OperationalCheck(
                name="eventing",
                status=CheckStatus.PASSED,
                detail=detail,
                critical=False,
            )
        ]

    def _retry_findings(self) -> list[OperationalCheck]:
        """Check the retry settings against what they will actually do."""
        retry = self._config.retry
        if not retry.enabled:
            # Reported, not warned about. A crawl that never wants a URL twice
            # is unusual and not wrong, and the setting says so plainly.
            return [
                OperationalCheck(
                    name="retry",
                    status=CheckStatus.PASSED,
                    detail=(
                        "retrying is disabled; a failed fetch is reported and the url is not "
                        "requeued, and a transient status is parsed like any other response"
                    ),
                    critical=False,
                )
            ]
        if retry.max_attempts == 1:
            return [
                OperationalCheck(
                    name="retry",
                    status=CheckStatus.WARNED,
                    detail=(
                        "retrying is enabled but max_attempts is 1, so no url is ever "
                        "attempted twice and the machinery does nothing"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_RETRY_MAX_ATTEMPTS above 1, or set "
                        "CRAWLER_RETRY_ENABLED=false to say so directly"
                    ),
                )
            ]
        # The worst case an operator should know before it happens: the last
        # attempt's backoff, which is what a URL waits through before it is
        # finally given up.
        last = min(
            retry.base_delay_seconds * retry.multiplier ** (retry.max_attempts - 2),
            retry.max_delay_seconds,
        )
        checks = [
            OperationalCheck(
                name="retry",
                status=CheckStatus.PASSED,
                detail=(
                    f"a failed fetch is attempted up to {retry.max_attempts} time(s), backing "
                    f"off from {retry.base_delay_seconds:g}s to at most {last:g}s"
                    f"{' with jitter' if retry.jitter else ''}; "
                    f"{len(retry.retry_status_codes)} status code(s) count as transient"
                ),
                critical=False,
            )
        ]
        if not retry.retry_status_codes:
            checks.append(
                OperationalCheck(
                    name="retry-statuses",
                    status=CheckStatus.WARNED,
                    detail=(
                        "no status codes are treated as transient, so a 503 is parsed as a "
                        "page and only connection failures are ever retried"
                    ),
                    critical=False,
                    remedy="set CRAWLER_RETRY_STATUS_CODES, or leave it unset for the defaults",
                )
            )
        return checks

    def _durability_findings(self) -> list[OperationalCheck]:
        """Check the frontier's durability settings against what it will do."""
        frontier = self._config.frontier
        crawler = self._config.crawler
        if not frontier.durable:
            # Reported, not warned about. Running without durability is a
            # deliberate configuration — every test node uses it — and a
            # diagnostic that fires on the default settings is one operators
            # learn to scroll past, which costs more than it ever catches.
            return [
                OperationalCheck(
                    name="frontier-durability",
                    status=CheckStatus.PASSED,
                    detail=(
                        f"the frontier is in memory, so a restart discards up to "
                        f"{frontier.max_size:,} queued URL(s); set CRAWLER_FRONTIER_DURABLE=true "
                        "to journal them instead"
                    ),
                    critical=False,
                )
            ]

        findings = [
            OperationalCheck(
                name="frontier-durability",
                status=CheckStatus.PASSED,
                detail=(
                    f"queued work is journalled to {frontier.storage_path} "
                    f"with synchronous={frontier.synchronous}"
                ),
                critical=False,
            )
        ]
        if frontier.in_flight_retention <= crawler.max_concurrent_fetches:
            findings.append(
                OperationalCheck(
                    name="frontier-in-flight-retention",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"the journal remembers {frontier.in_flight_retention} dispatched URL(s) "
                        f"but {crawler.max_concurrent_fetches} can be in flight at once; a crash "
                        "would lose the ones it had already forgotten"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_FRONTIER_IN_FLIGHT_RETENTION well above "
                        "CRAWLER_MAX_CONCURRENT_FETCHES — a few hundred rows cost nothing"
                    ),
                )
            )
        return findings

    def _capacity_findings(self) -> list[OperationalCheck]:
        """Check the sizing settings are consistent with each other."""
        bloom = self._config.bloom_filter
        frontier = self._config.frontier
        http = self._config.http
        findings: list[OperationalCheck] = []

        if frontier.max_size > bloom.expected_items:
            findings.append(
                OperationalCheck(
                    name="bloom-sizing",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"the frontier holds up to {frontier.max_size:,} URLs but the filter is "
                        f"sized for {bloom.expected_items:,}; the filter will saturate and start "
                        "discarding new URLs as duplicates"
                    ),
                    critical=False,
                    remedy="raise CRAWLER_BLOOM_EXPECTED_ITEMS to the crawl's real URL count",
                )
            )
        else:
            findings.append(
                OperationalCheck(
                    name="bloom-sizing",
                    status=CheckStatus.PASSED,
                    detail=(
                        f"sized for {bloom.expected_items:,} URLs at a "
                        f"{bloom.false_positive_rate:.2%} target error rate"
                    ),
                    critical=False,
                )
            )

        if http.max_connections_per_host > self._config.rate_limiter.burst_capacity:
            findings.append(
                OperationalCheck(
                    name="connection-limits",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"the pool allows {http.max_connections_per_host} connections per host "
                        f"but politeness permits a burst of only "
                        f"{self._config.rate_limiter.burst_capacity}; the extra connections "
                        "cannot be used and only consume file descriptors"
                    ),
                    critical=False,
                    remedy="lower CRAWLER_HTTP_MAX_CONNECTIONS_PER_HOST towards the burst capacity",
                )
            )

        if http.max_connections < self._config.crawler.max_concurrent_fetches:
            findings.append(
                OperationalCheck(
                    name="fetch-concurrency",
                    status=CheckStatus.WARNED,
                    detail=(
                        f"{self._config.crawler.max_concurrent_fetches} concurrent fetches are "
                        f"allowed but the pool caps at {http.max_connections} connections; "
                        "fetches will queue behind the pool rather than run"
                    ),
                    critical=False,
                    remedy=(
                        "raise CRAWLER_HTTP_MAX_CONNECTIONS to at least "
                        "CRAWLER_MAX_CONCURRENT_FETCHES"
                    ),
                )
            )
        return findings

    def _report(self, report: CheckReport) -> None:
        """Record the findings, at a level matching what was found."""
        extra = {
            "kind": report.kind,
            "findings": len(report.warnings) + len(report.failures),
            "warnings": [check.name for check in report.warnings],
            "failures": [check.name for check in report.failures],
        }
        if report.warnings or report.failures:
            _logger.warning("configuration diagnostics found something", extra=extra)
        else:
            _logger.info("configuration diagnostics clean", extra=extra)

    def __repr__(self) -> str:
        return f"ConfigurationDiagnostics(node_id={self._config.crawler.node_id!r})"


def _render(value: object) -> str:
    """Return a display rendering of a configuration value.

    Mappings are flattened to ``key=value`` pairs rather than shown as a
    ``dict`` repr, because the one mapping in the configuration is the peer
    list and it is read far more often than anything else here.
    """
    if isinstance(value, dict):
        if not value:
            return "<none>"
        return ",".join(f"{key}={item}" for key, item in sorted(value.items()))
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)
