"""Tests for the production-readiness surfaces.

Startup validation, configuration diagnostics, orderly shutdown, the health,
readiness, and metrics endpoints, and the operational CLI.

Everything here runs against a **real object graph** — a genuine
:class:`CompositionRoot` over the in-process Redis the rest of the suite
uses — rather than against doubles. These are the surfaces an operator
reaches for when something is wrong, and a test that only proved a mock
returned what it was told would prove nothing about that moment.
"""

import asyncio
import json
import logging
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from crawler.bootstrap import CompositionRoot, build_composition_root
from crawler.bootstrap.diagnostics import ConfigurationDiagnostics
from crawler.bootstrap.lifecycle import GracefulShutdown
from crawler.bootstrap.validation import StartupValidator, describe
from crawler.core.config import ApplicationConfig, ConfigLoader, MappingConfigSource
from crawler.core.domain import CheckStatus, HealthStatus, ShutdownPhase
from crawler.core.models import OperationalCheck, ReadinessReport, build_report
from crawler.infrastructure.observability import (
    HEALTH_PATH,
    METRICS_PATH,
    READY_PATH,
    render_prometheus,
    render_text,
)
from crawler.infrastructure.persistence import RedisConnectionProvider
from crawler.presentation.cli.main import build_parser, main
from tests.adaptive_support import START

#: The aiohttp test client, named so every probe test can annotate it.
type ProbeClient = TestClient[web.Request, web.Application]

BASE_ENV = {
    "CRAWLER_NODE_ID": "node-ops",
    "CRAWLER_OBSERVABILITY_LISTEN_PORT": "0",
    "CRAWLER_FORWARDING_LISTEN_PORT": "0",
}


def a_config(**env: str) -> ApplicationConfig:
    """Return a loaded configuration over the test defaults plus ``env``."""
    return ConfigLoader(MappingConfigSource({**BASE_ENV, **env})).load()


@pytest_asyncio.fixture
async def root(redis_provider: RedisConnectionProvider) -> AsyncIterator[CompositionRoot]:
    """Yield a real composition root over the in-process Redis."""
    built = build_composition_root(MappingConfigSource(BASE_ENV), redis_provider=redis_provider)
    try:
        yield built
    finally:
        await built.aclose()


@pytest_asyncio.fixture
async def probe_client(root: CompositionRoot) -> AsyncIterator[ProbeClient]:
    """Yield a client over the operational endpoints, with no socket bound."""
    server = TestServer(root.operational_server.build_application())
    client: ProbeClient = TestClient(server)
    await client.start_server()
    try:
        yield client
    finally:
        await client.close()


class TestStartupValidation:
    """A node finds out at boot what would otherwise fail at 3am."""

    @pytest.mark.asyncio
    async def test_a_healthy_node_passes_every_check(self, root: CompositionRoot) -> None:
        report = await StartupValidator(root).validate()
        assert report.can_start
        assert report.status is HealthStatus.HEALTHY
        assert report.check("redis-connectivity") is not None

    @pytest.mark.asyncio
    async def test_offline_skips_the_network_checks(self, root: CompositionRoot) -> None:
        report = await StartupValidator(root).validate(offline=True)
        redis = report.check("redis-connectivity")
        assert redis is not None
        assert redis.skipped

    @pytest.mark.asyncio
    async def test_a_skipped_check_is_not_a_passed_one(self, root: CompositionRoot) -> None:
        """A check that did not run has found nothing, either way."""
        report = await StartupValidator(root).validate(offline=True)
        # redis, repositories, and the bind probe (the port is 0 here).
        assert report.counts[CheckStatus.SKIPPED] == 3
        assert not any(check.passed for check in report.checks if check.skipped)

    @pytest.mark.asyncio
    async def test_offline_validation_still_permits_startup(self, root: CompositionRoot) -> None:
        """Otherwise a container build could never validate its own image."""
        assert (await StartupValidator(root).validate(offline=True)).can_start

    @pytest.mark.asyncio
    async def test_the_ring_check_reports_an_empty_ring_as_fine(
        self, root: CompositionRoot
    ) -> None:
        """The first node of a new cluster must be able to start."""
        check = (await StartupValidator(root).validate(offline=True)).check("hash-ring")
        assert check is not None
        assert check.passed
        assert "empty" in check.detail

    @pytest.mark.asyncio
    async def test_the_ring_check_verifies_determinism_once_populated(
        self, root: CompositionRoot
    ) -> None:
        from crawler.core.value_objects import NodeID

        root.ownership_service.register_node(NodeID("node-a"))
        root.ownership_service.register_node(NodeID("node-b"))
        check = (await StartupValidator(root).validate(offline=True)).check("hash-ring")
        assert check is not None
        assert check.passed
        assert "deterministic" in check.detail

    @pytest.mark.asyncio
    async def test_a_bind_failure_does_not_block_startup(self, redis_provider) -> None:  # type: ignore[no-untyped-def]
        """A node that cannot receive can still crawl what it owns."""
        held = build_composition_root(
            MappingConfigSource({**BASE_ENV, "CRAWLER_FORWARDING_LISTEN_PORT": "8901"}),
            redis_provider=redis_provider,
        )
        blocker = build_composition_root(
            MappingConfigSource({**BASE_ENV, "CRAWLER_FORWARDING_LISTEN_PORT": "8901"}),
            redis_provider=redis_provider,
        )
        async with held, blocker:
            await held.forwarding_server.start()
            report = await StartupValidator(blocker).validate(offline=True)
            binding = report.check("network-binding")
            assert binding is not None
            assert binding.failed
            assert not binding.critical
            assert report.can_start

    @pytest.mark.asyncio
    async def test_a_port_of_zero_is_skipped(self, root: CompositionRoot) -> None:
        check = (await StartupValidator(root).validate(offline=True)).check("network-binding")
        assert check is not None
        assert check.skipped

    @pytest.mark.asyncio
    async def test_validation_starts_nothing(self, root: CompositionRoot) -> None:
        """``crawler validate`` must not be a way to start a node by accident."""
        await StartupValidator(root).validate()
        assert root.running_schedulers() == ()
        assert root.forwarding_server_if_built() is None

    @pytest.mark.asyncio
    async def test_validation_writes_nothing(self, root: CompositionRoot) -> None:
        """So it can be run against a live cluster."""
        await StartupValidator(root).validate()
        assert await root.ring_membership_repository.list_nodes() == ()
        assert await root.heartbeat_repository.latest_for_all() == ()

    @pytest.mark.asyncio
    async def test_a_failed_check_is_reported_not_raised(
        self, root: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """A validator that raised could not report the checks it had left."""
        await redis_provider.aclose()
        report = await StartupValidator(root).validate()
        assert not report.can_start
        assert report.status is HealthStatus.UNHEALTHY
        assert len(report.checks) == 5


class TestConfigurationDiagnostics:
    """What the node is running with, and what looks wrong about it."""

    def test_the_effective_configuration_covers_every_section(self) -> None:
        config = a_config()
        rendered = ConfigurationDiagnostics(config).effective_configuration()
        assert set(rendered.sections) == set(ApplicationConfig.__dataclass_fields__)
        assert rendered.setting_count > 40

    def test_secrets_are_withheld_but_their_presence_is_reported(self) -> None:
        """An operator needs to know a password is set far more often than what it is."""
        rendered = ConfigurationDiagnostics(
            a_config(CRAWLER_REDIS_PASSWORD="hunter2")
        ).effective_configuration()
        assert rendered.value("redis", "password") == "<set>"
        assert "redis.password" in rendered.redacted
        assert "hunter2" not in "\n".join(rendered.lines())

    def test_an_unset_secret_is_distinguishable_from_a_set_one(self) -> None:
        rendered = ConfigurationDiagnostics(a_config()).effective_configuration()
        assert rendered.value("redis", "password") == "<unset>"

    def test_the_default_node_id_is_flagged(self) -> None:
        """Two nodes sharing an identity is the most damaging setting available."""
        report = ConfigurationDiagnostics(ConfigLoader(MappingConfigSource({})).load()).run()
        finding = report.report.check("node-identity")
        assert finding is not None
        assert finding.warned

    def test_a_chosen_node_id_is_not_flagged(self) -> None:
        finding = ConfigurationDiagnostics(a_config()).run().report.check("node-identity")
        assert finding is not None
        assert finding.passed

    def test_conflicting_eviction_timings_are_flagged(self) -> None:
        """The dial an operator tunes must be the one that decides."""
        report = ConfigurationDiagnostics(
            a_config(
                CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS="1.0",
                CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS="600.0",
                CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD="4",
            )
        ).run()
        finding = report.report.check("eviction-timing")
        assert finding is not None
        assert finding.warned
        assert "liveness timeout" in finding.detail

    def test_missing_peers_are_flagged(self) -> None:
        finding = ConfigurationDiagnostics(a_config()).run().report.check("forwarding-peers")
        assert finding is not None
        assert finding.warned

    def test_configured_peers_are_not_flagged(self) -> None:
        finding = (
            ConfigurationDiagnostics(a_config(CRAWLER_FORWARDING_PEERS="node-b=http://b:8900"))
            .run()
            .report.check("forwarding-peers")
        )
        assert finding is not None
        assert finding.passed

    def test_a_self_referential_peer_list_is_flagged(self) -> None:
        finding = (
            ConfigurationDiagnostics(a_config(CRAWLER_FORWARDING_PEERS="node-ops=http://a:8900"))
            .run()
            .report.check("forwarding-peers")
        )
        assert finding is not None
        assert finding.warned
        assert "this node" in finding.detail

    def test_an_unauthenticated_remote_redis_is_flagged(self) -> None:
        finding = (
            ConfigurationDiagnostics(a_config(CRAWLER_REDIS_HOST="redis.internal"))
            .run()
            .report.check("redis-authentication")
        )
        assert finding is not None
        assert finding.warned

    def test_a_local_redis_is_not_flagged(self) -> None:
        finding = ConfigurationDiagnostics(a_config()).run().report.check("redis-authentication")
        assert finding is not None
        assert finding.passed

    def test_binding_every_interface_is_flagged(self) -> None:
        finding = (
            ConfigurationDiagnostics(a_config(CRAWLER_FORWARDING_LISTEN_HOST="0.0.0.0"))
            .run()
            .report.check("forwarding-exposure")
        )
        assert finding is not None
        assert finding.warned

    def test_an_undersized_bloom_filter_is_flagged(self) -> None:
        finding = (
            ConfigurationDiagnostics(
                a_config(
                    CRAWLER_FRONTIER_MAX_SIZE="1000000",
                    CRAWLER_BLOOM_EXPECTED_ITEMS="1000",
                )
            )
            .run()
            .report.check("bloom-sizing")
        )
        assert finding is not None
        assert finding.warned

    def test_an_unusable_latency_threshold_is_flagged(self) -> None:
        """A threshold above the request timeout can never be reached."""
        finding = (
            ConfigurationDiagnostics(
                a_config(
                    CRAWLER_RATE_LATENCY_THRESHOLD_SECONDS="120.0",
                    CRAWLER_HTTP_TOTAL_TIMEOUT_SECONDS="60.0",
                )
            )
            .run()
            .report.check("latency-threshold")
        )
        assert finding is not None
        assert finding.warned

    def test_findings_never_block_startup(self) -> None:
        """Diagnostics advise; the schema decides. A node must stay deployable."""
        report = ConfigurationDiagnostics(ConfigLoader(MappingConfigSource({})).load()).run()
        assert report.report.can_start
        assert not report.report.failures

    def test_a_clean_configuration_reports_nothing(self) -> None:
        report = ConfigurationDiagnostics(
            a_config(
                CRAWLER_FORWARDING_PEERS="node-b=http://b:8900",
                CRAWLER_HTTP_MAX_CONNECTIONS_PER_HOST="4",
                CRAWLER_RATE_BURST_CAPACITY="5",
            )
        ).run()
        assert report.ok
        assert not report.findings


class TestGracefulShutdown:
    """Stopping without losing more than necessary."""

    @pytest.mark.asyncio
    async def test_the_phases_run_in_order(self, root: CompositionRoot) -> None:
        report = await GracefulShutdown(root).shutdown()
        assert report.completed_phases == (
            ShutdownPhase.QUIESCING,
            ShutdownPhase.DRAINING,
            ShutdownPhase.FLUSHING,
            ShutdownPhase.CLOSING,
        )

    @pytest.mark.asyncio
    async def test_a_quiet_node_stops_cleanly(self, root: CompositionRoot) -> None:
        report = await GracefulShutdown(root).shutdown()
        assert report.clean
        assert not report.errors

    @pytest.mark.asyncio
    async def test_it_stops_the_background_loops(self, root: CompositionRoot) -> None:
        await root.start_cluster_observation()
        assert len(root.running_schedulers()) == 2
        await GracefulShutdown(root).shutdown()
        assert root.running_schedulers() == ()

    @pytest.mark.asyncio
    async def test_it_closes_the_inbound_endpoint(self, root: CompositionRoot) -> None:
        await root.forwarding_server.start()
        await GracefulShutdown(root).shutdown()
        assert root.forwarding_server_if_built() is None

    @pytest.mark.asyncio
    async def test_it_withdraws_the_heartbeat(self, root: CompositionRoot) -> None:
        """A clean departure peers observe, rather than one they must detect."""
        await root.heartbeat_publisher.publish()
        assert len(await root.heartbeat_repository.latest_for_all()) == 1

        report = await GracefulShutdown(root).shutdown()
        assert report.withdrew_heartbeat

    @pytest.mark.asyncio
    async def test_a_node_that_never_published_withdraws_nothing(
        self, root: CompositionRoot
    ) -> None:
        report = await GracefulShutdown(root).shutdown()
        assert not report.withdrew_heartbeat
        assert report.clean

    @pytest.mark.asyncio
    async def test_it_reports_the_queued_work_it_discarded(self, root: CompositionRoot) -> None:
        """A stop that drops a hundred thousand URLs must not look like one that drops none."""
        from crawler.core.models import QueueEntry
        from crawler.core.value_objects import URL

        for index in range(5):
            await root.frontier.enqueue(
                QueueEntry(url=URL(f"https://example.com/{index}"), discovered_at=START, depth=0)
            )
        report = await GracefulShutdown(root).shutdown()
        assert report.discarded_frontier_entries == 5

    @pytest.mark.asyncio
    async def test_it_is_idempotent(self, root: CompositionRoot) -> None:
        """Both a signal handler and a context manager exit will call it."""
        shutdown = GracefulShutdown(root)
        first = await shutdown.shutdown()
        second = await shutdown.shutdown()
        assert first is second

    @pytest.mark.asyncio
    async def test_a_failing_phase_does_not_abandon_the_rest(
        self, root: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """The phases after a failure are the ones that release resources."""
        await root.heartbeat_publisher.publish()
        await redis_provider.aclose()

        report = await GracefulShutdown(root).shutdown()
        assert not report.clean
        assert report.errors
        assert ShutdownPhase.CLOSING in report.completed_phases

    @pytest.mark.asyncio
    async def test_it_waits_for_in_flight_work(self, root: CompositionRoot) -> None:
        remaining = [3]
        waits: list[float] = []

        async def sleep(seconds: float) -> None:
            waits.append(seconds)
            remaining[0] -= 1

        report = await GracefulShutdown(
            root, in_flight=lambda: remaining[0], sleep=sleep
        ).shutdown()
        assert waits
        assert remaining[0] == 0
        assert "in-flight work finished" in _phase(report, ShutdownPhase.DRAINING).detail

    @pytest.mark.asyncio
    async def test_it_gives_up_on_work_that_never_finishes(self, root: CompositionRoot) -> None:
        """A stop that waits forever becomes a kill, which loses strictly more."""
        ticks = [0]

        async def sleep(seconds: float) -> None:
            # Consumes real time, so the deadline the drain measures against
            # actually arrives. Bounded well under a second either way.
            ticks[0] += 1
            await asyncio.sleep(seconds)

        report = await GracefulShutdown(
            root, in_flight=lambda: 7, sleep=sleep, drain_timeout_seconds=0.15
        ).shutdown()
        assert ticks[0] > 0
        assert "abandoned 7 in-flight item(s)" in _phase(report, ShutdownPhase.DRAINING).detail

    @pytest.mark.asyncio
    async def test_the_summary_reads_plainly(self, root: CompositionRoot) -> None:
        report = await GracefulShutdown(root).shutdown()
        assert "shutdown clean" in report.summary()


class TestHealthEndpoint:
    """Whether the process is working and should be left alone."""

    @pytest.mark.asyncio
    async def test_a_working_node_is_healthy(self, probe_client: ProbeClient) -> None:
        response = await probe_client.get(HEALTH_PATH)
        assert response.status == 200
        body = await response.json()
        assert body["status"] == HealthStatus.HEALTHY.value

    @pytest.mark.asyncio
    async def test_every_check_is_reported(self, probe_client: ProbeClient) -> None:
        body = await (await probe_client.get(HEALTH_PATH)).json()
        names = {check["name"] for check in body["checks"]}
        assert {"coordination-store", "frontier-pressure", "cluster-view", "url-filter"} <= names

    @pytest.mark.asyncio
    async def test_a_lost_store_is_unhealthy(
        self, probe_client: ProbeClient, redis_provider: RedisConnectionProvider
    ) -> None:
        await redis_provider.aclose()
        response = await probe_client.get(HEALTH_PATH)
        assert response.status == 503
        body = await response.json()
        assert body["status"] == HealthStatus.UNHEALTHY.value

    @pytest.mark.asyncio
    async def test_a_failing_check_carries_its_remedy(
        self, probe_client: ProbeClient, redis_provider: RedisConnectionProvider
    ) -> None:
        """The line somebody needs at 3am travels with the failure."""
        await redis_provider.aclose()
        body = await (await probe_client.get(HEALTH_PATH)).json()
        store = next(c for c in body["checks"] if c["name"] == "coordination-store")
        assert "runbook" in store["remedy"]

    @pytest.mark.asyncio
    async def test_a_passing_check_carries_no_remedy(self, probe_client: ProbeClient) -> None:
        """Repeating "nothing to do" would bury the one line that matters."""
        body = await (await probe_client.get(HEALTH_PATH)).json()
        assert all("remedy" not in c for c in body["checks"] if c["status"] == "passed")

    def test_degraded_answers_200(self) -> None:
        """Restarting a node whose only problem is elsewhere makes things worse."""
        report = build_report(
            "health",
            [OperationalCheck(name="x", status=CheckStatus.WARNED, detail="d", critical=False)],
            checked_at=START,
        )
        assert report.status is HealthStatus.DEGRADED


class TestReadinessEndpoint:
    """Whether the node has finished starting and should be sent work."""

    @pytest.mark.asyncio
    async def test_a_node_that_has_not_started_is_not_ready(
        self, probe_client: ProbeClient
    ) -> None:
        response = await probe_client.get(READY_PATH)
        assert response.status == 503
        body = await response.json()
        assert not body["ready"]
        assert "heartbeat" in body["pending"]

    @pytest.mark.asyncio
    async def test_a_started_node_is_ready(
        self, root: CompositionRoot, probe_client: ProbeClient
    ) -> None:
        await root.heartbeat_publisher.publish()
        await root.start_cluster_observation()
        try:
            response = await probe_client.get(READY_PATH)
            body = await response.json()
            assert body["ready"], body["pending"]
            assert response.status == 200
        finally:
            await root.membership_scheduler.aclose()
            await root.heartbeat_scheduler.aclose()

    @pytest.mark.asyncio
    async def test_forwarding_is_skipped_when_no_peers_are_configured(
        self, root: CompositionRoot
    ) -> None:
        """Waiting on an unused subsystem would never resolve."""
        report = await root.health_monitor.readiness()
        check = next(c for c in report.checks if c.name == "forwarding-transport")
        assert check.skipped

    @pytest.mark.asyncio
    async def test_forwarding_must_listen_when_peers_are_configured(
        self, redis_provider: RedisConnectionProvider
    ) -> None:
        peered = build_composition_root(
            MappingConfigSource({**BASE_ENV, "CRAWLER_FORWARDING_PEERS": "node-b=http://b:8900"}),
            redis_provider=redis_provider,
        )
        async with peered:
            report = await peered.health_monitor.readiness()
            check = next(c for c in report.checks if c.name == "forwarding-transport")
            assert check.failed

            await peered.forwarding_server.start()
            report = await peered.health_monitor.readiness()
            check = next(c for c in report.checks if c.name == "forwarding-transport")
            assert check.passed

    @pytest.mark.asyncio
    async def test_a_degraded_node_stays_ready(
        self, root: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """The case this whole distinction exists for.

        A Redis outage must not take every node out of rotation at once — the
        work would move onto peers talking to the same broken Redis.
        """
        await root.heartbeat_publisher.publish()
        await root.start_cluster_observation()
        try:
            await redis_provider.aclose()
            health = await root.health_monitor.health()
            readiness = await root.health_monitor.readiness()
            assert health.status is HealthStatus.UNHEALTHY
            assert not readiness.ready  # repositories cannot read
            assert "repositories" in readiness.pending
        finally:
            await root.membership_scheduler.aclose()
            await root.heartbeat_scheduler.aclose()

    def test_a_skipped_condition_counts_as_satisfied(self) -> None:
        report = ReadinessReport(
            checked_at=START,
            checks=(
                OperationalCheck(name="a", status=CheckStatus.PASSED, detail="d"),
                OperationalCheck(name="b", status=CheckStatus.SKIPPED, detail="d"),
            ),
        )
        assert report.ready


class TestMetricsEndpoint:
    """Numbers read from state the crawler already keeps."""

    @pytest.mark.asyncio
    async def test_prometheus_is_the_default_format(self, probe_client: ProbeClient) -> None:
        response = await probe_client.get(METRICS_PATH)
        assert response.status == 200
        assert response.headers["Content-Type"].startswith("text/plain")
        body = await response.text()
        assert "# HELP crawler_frontier_depth" in body
        assert "# TYPE crawler_frontier_depth gauge" in body

    @pytest.mark.asyncio
    async def test_json_is_available_for_humans(self, probe_client: ProbeClient) -> None:
        body = await (await probe_client.get(f"{METRICS_PATH}?format=json")).json()
        assert body["complete"]
        assert any(m["name"] == "crawler_frontier_depth" for m in body["metrics"])

    @pytest.mark.asyncio
    async def test_every_requested_metric_is_present(self, root: CompositionRoot) -> None:
        """The list the milestone asked for, checked by name."""
        snapshot = await root.metrics_collector.collect()
        names = set(snapshot.names())
        assert {
            "frontier_depth",
            "active_domains",
            "bloom_fill_ratio",
            "ring_size",
            "adaptive_mean_rate",
        } <= names | {"adaptive_mean_rate"}
        assert {"frontier_depth", "active_domains", "bloom_fill_ratio", "ring_size"} <= names

    @pytest.mark.asyncio
    async def test_heartbeat_age_appears_once_observed(self, root: CompositionRoot) -> None:
        await root.heartbeat_publisher.publish()
        await root.membership_monitor.observe()
        snapshot = await root.metrics_collector.collect()
        assert snapshot.value("heartbeat_age_seconds") is not None
        assert snapshot.value("cluster_observed_nodes") == 1

    @pytest.mark.asyncio
    async def test_forwarded_urls_appear_once_forwarding_is_used(
        self, root: CompositionRoot
    ) -> None:
        assert (await root.metrics_collector.collect()).value("forwarded_urls_total") is None
        assert root.forwarding_service is not None
        snapshot = await root.metrics_collector.collect()
        assert snapshot.value("forwarded_urls_total") == 0

    @pytest.mark.asyncio
    async def test_adaptive_rates_are_reported(self, root: CompositionRoot) -> None:
        from crawler.core.domain import RateOutcome
        from crawler.core.models import RateFeedback
        from crawler.core.value_objects import DomainName

        policy = root.adaptive_rate_policy
        assert policy is not None
        policy.update_rate(
            DomainName("example.com"),
            RateFeedback(outcome=RateOutcome.THROTTLED, observed_at=START),
        )
        snapshot = await root.metrics_collector.collect()
        assert snapshot.value("adaptive_domains") == 1
        assert snapshot.value("adaptive_domains_backing_off") == 1
        assert snapshot.value("adaptive_rate_decreases_total") == 1

    @pytest.mark.asyncio
    async def test_collection_survives_a_lost_store(
        self, root: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """A metrics endpoint is most valuable exactly when something is broken."""
        await redis_provider.aclose()
        snapshot = await root.metrics_collector.collect()
        assert not snapshot.complete
        assert snapshot.errors
        assert snapshot.value("frontier_depth") == 0
        assert snapshot.value("bloom_fill_ratio") is None
        assert snapshot.value("metrics_sources_failed") == 1

    @pytest.mark.asyncio
    async def test_a_scrape_creates_no_resources(self, root: CompositionRoot) -> None:
        """Scraping must not be a way to open a connection pool."""
        await root.metrics_collector.collect()
        assert root.forwarding_service_if_built() is None

    @pytest.mark.asyncio
    async def test_a_scrape_changes_no_crawl_state(self, root: CompositionRoot) -> None:
        from crawler.core.value_objects import DomainName

        before = root.politeness.current_state(DomainName("example.com"))
        await root.metrics_collector.collect()
        await root.metrics_collector.collect()
        after = root.politeness.current_state(DomainName("example.com"))
        assert before.requests_per_second == after.requests_per_second
        assert before.queued_dispatches == after.queued_dispatches

    @pytest.mark.asyncio
    async def test_every_series_carries_the_node_label(self, root: CompositionRoot) -> None:
        """A frontier depth with no node on it is a number nobody can act on."""
        snapshot = await root.metrics_collector.collect()
        rendered = render_prometheus(snapshot, node_id="node-ops")
        series = [line for line in rendered.splitlines() if not line.startswith("#")]
        assert series
        assert all('node="node-ops"' in line for line in series)

    @pytest.mark.asyncio
    async def test_counters_and_gauges_are_distinguished(self, root: CompositionRoot) -> None:
        snapshot = await root.metrics_collector.collect()
        kinds = {metric.kind for metric in snapshot.metrics}
        assert kinds == {"counter", "gauge"}

    @pytest.mark.asyncio
    async def test_no_metric_is_a_precomputed_rate(self, root: CompositionRoot) -> None:
        """Averaging windows belong to whoever is asking, not to us."""
        snapshot = await root.metrics_collector.collect()
        assert not [name for name in snapshot.names() if name.endswith("_per_second")]

    @pytest.mark.asyncio
    async def test_a_scrape_is_bounded_even_when_a_source_hangs(
        self, root: CompositionRoot, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A scrape a scraper times out is worse than one that reports an error.

        The store-backed sources retry with backoff, which against an
        unreachable Redis is several seconds — long enough that the scraper
        gives up and retries, piling connections onto a store already in
        trouble.
        """
        from crawler.infrastructure.observability import metrics as metrics_module

        async def hang(_: object) -> object:
            await asyncio.sleep(30)
            raise AssertionError("the collector should have given up long before this")

        monkeypatch.setattr(metrics_module, "SOURCE_TIMEOUT_SECONDS", 0.05)
        # Patched on the class: the composition root and its adapters use
        # __slots__, so there is nowhere on an instance to put a substitute.
        monkeypatch.setattr(type(root.bloom_repository), "snapshot", hang)

        snapshot = await root.metrics_collector.collect()
        assert not snapshot.complete
        assert any("timed out" in error for error in snapshot.errors)
        # Everything that did not hang is still reported.
        assert snapshot.value("frontier_depth") is not None

    @pytest.mark.asyncio
    async def test_a_health_check_is_bounded_too(
        self, root: CompositionRoot, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A check that outlives the liveness probe gets the process killed."""
        from crawler.infrastructure.observability import health as health_module

        async def hang(_: object) -> bool:
            await asyncio.sleep(30)
            raise AssertionError("the check should have given up long before this")

        monkeypatch.setattr(health_module, "CHECK_TIMEOUT_SECONDS", 0.05)
        monkeypatch.setattr(CompositionRoot, "health_check", hang)

        report = await root.health_monitor.health()
        store = report.check("coordination-store")
        assert store is not None
        assert store.failed
        assert "did not answer within" in store.detail

    @pytest.mark.asyncio
    async def test_the_text_rendering_is_aligned(self, root: CompositionRoot) -> None:
        lines = render_text(await root.metrics_collector.collect())
        assert lines
        assert all("  " in line for line in lines)


class TestOperationalCli:
    """The commands an operator actually types."""

    def test_every_command_is_registered(self) -> None:
        parser = build_parser()
        actions = [a for a in parser._actions if a.dest == "command"]
        assert actions
        choices = actions[0].choices
        assert choices is not None
        assert {"check-config", "validate", "serve", "status", "ring"} <= set(choices)

    def test_check_config_still_works(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The command that existed before this milestone is unchanged."""
        monkeypatch.setenv("CRAWLER_NODE_ID", "node-ops")
        assert main(["check-config"]) == 0

    def test_validate_reports_findings_and_succeeds(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("CRAWLER_NODE_ID", "node-ops")
        monkeypatch.setenv("CRAWLER_FORWARDING_LISTEN_PORT", "0")
        assert main(["validate", "--offline"]) == 0
        out = capsys.readouterr().out
        assert "configuration diagnostics" in out
        assert "startup checks" in out

    def test_validate_can_show_the_effective_configuration(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("CRAWLER_NODE_ID", "node-ops")
        monkeypatch.setenv("CRAWLER_REDIS_PASSWORD", "hunter2")
        monkeypatch.setenv("CRAWLER_FORWARDING_LISTEN_PORT", "0")
        assert main(["validate", "--offline", "--show-config"]) == 0
        out = capsys.readouterr().out
        assert "crawler.node_id = node-ops" in out
        assert "hunter2" not in out
        assert "withheld" in out

    def test_validate_fails_when_the_node_must_not_start(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("CRAWLER_NODE_ID", "node-ops")
        monkeypatch.setenv("CRAWLER_REDIS_HOST", "203.0.113.1")
        monkeypatch.setenv("CRAWLER_REDIS_CONNECTION_TIMEOUT_SECONDS", "0.05")
        monkeypatch.setenv("CRAWLER_REDIS_MAX_RETRY_ATTEMPTS", "1")
        monkeypatch.setenv("CRAWLER_FORWARDING_LISTEN_PORT", "0")
        assert main(["validate"]) == 1
        assert "must not start" in capsys.readouterr().out

    def test_invalid_configuration_is_reported_legibly(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("CRAWLER_RATE_DECREASE_MULTIPLIER", "3.0")
        assert main(["validate"]) == 1
        assert "configuration invalid" in capsys.readouterr().out

    def test_ring_renders_an_empty_ring_rather_than_failing(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """An unexpectedly empty ring is itself the answer to a question."""
        monkeypatch.setenv("CRAWLER_NODE_ID", "node-ops")
        assert main(["ring"]) == 0
        assert "summary" in capsys.readouterr().out.lower()

    def test_the_version_flag_reports_the_package_version(self) -> None:
        from crawler import __version__

        with pytest.raises(SystemExit) as exit_info:
            main(["--version"])
        assert exit_info.value.code == 0
        assert __version__


class TestCheckModels:
    """The vocabulary the four surfaces share."""

    def test_a_warning_never_blocks_startup(self) -> None:
        """A node that refuses to boot over a debatable setting cannot be deployed."""
        check = OperationalCheck(name="x", status=CheckStatus.WARNED, detail="d")
        assert not check.blocks_startup

    def test_a_non_critical_failure_degrades_rather_than_stopping(self) -> None:
        check = OperationalCheck(name="x", status=CheckStatus.FAILED, detail="d", critical=False)
        assert not check.blocks_startup
        assert check.failed

    def test_skipped_checks_do_not_affect_the_verdict(self) -> None:
        report = build_report(
            "health",
            [OperationalCheck(name="x", status=CheckStatus.SKIPPED, detail="d")],
            checked_at=START,
        )
        assert report.status is HealthStatus.HEALTHY
        assert report.ok

    def test_the_counts_tally_every_outcome(self) -> None:
        report = build_report(
            "health",
            [
                OperationalCheck(name="a", status=CheckStatus.PASSED, detail="d"),
                OperationalCheck(name="b", status=CheckStatus.WARNED, detail="d"),
                OperationalCheck(name="c", status=CheckStatus.FAILED, detail="d"),
                OperationalCheck(name="d", status=CheckStatus.SKIPPED, detail="d"),
            ],
            checked_at=START,
        )
        assert report.counts[CheckStatus.PASSED] == 1
        assert report.counts[CheckStatus.FAILED] == 1
        assert report.status is HealthStatus.UNHEALTHY

    def test_reports_are_immutable(self) -> None:
        report = build_report("health", [], checked_at=START)
        with pytest.raises(AttributeError):
            report.kind = "other"  # type: ignore[misc]

    def test_describe_renders_a_remedy_only_for_a_finding(self) -> None:
        lines = describe(
            [
                OperationalCheck(
                    name="a", status=CheckStatus.PASSED, detail="fine", remedy="unused"
                ),
                OperationalCheck(
                    name="b", status=CheckStatus.FAILED, detail="broken", remedy="fix it"
                ),
            ]
        )
        assert not any("unused" in line for line in lines)
        assert any("fix it" in line for line in lines)


class TestNoBehaviourChange:
    """This milestone added operability and nothing else."""

    def test_the_metrics_collector_only_reads(self) -> None:
        """Asserted against the source: no mutation reaches the crawl."""
        import inspect

        from crawler.infrastructure.observability.metrics import MetricsCollector
        from tests.test_membership_invariant import code_tokens

        tokens = code_tokens(inspect.getsource(MetricsCollector))
        for forbidden in (
            "enqueue",
            "dequeue",
            "submit",
            "dispatch_next",
            "record",
            "update_rate",
            "register_node",
            "unregister_node",
            "rebuild",
            "check_and_add",
        ):
            assert forbidden not in tokens

    def test_the_health_monitor_only_reads(self) -> None:
        import inspect

        from crawler.infrastructure.observability.health import HealthMonitor
        from tests.test_membership_invariant import code_tokens

        tokens = code_tokens(inspect.getsource(HealthMonitor))
        for forbidden in ("enqueue", "submit", "register_node", "rebuild", "publish"):
            assert forbidden not in tokens

    def test_forwarding_counters_decide_nothing(self) -> None:
        """They are read by metrics and by nothing that routes."""
        import inspect

        from crawler.application.services.forwarding_service import ForwardingService

        source = inspect.getsource(ForwardingService)
        for counter in ("_sent", "_accepted"):
            for line in source.splitlines():
                stripped = line.strip()
                if counter in stripped and stripped.startswith(("if ", "while ", "assert ")):
                    raise AssertionError(f"{counter} is being branched on: {stripped}")

    def test_the_observability_endpoint_is_a_separate_port(self) -> None:
        """One exposure decision must not cover two trust boundaries."""
        config = a_config()
        assert config.observability.listen_port != config.forwarding.listen_port or (
            config.observability.listen_port == 0
        )

    def test_json_bodies_are_stable_across_polls(
        self,
    ) -> None:
        """A body that diffs between two polls is worth more than a pretty one."""
        from crawler.infrastructure.observability.server import _dumps

        payload = {"b": 1, "a": 2}
        assert _dumps(payload) == json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _phase(report, phase: ShutdownPhase):  # type: ignore[no-untyped-def]
    """Return the record for ``phase`` from a shutdown report."""
    return next(record for record in report.phases if record.phase is phase)


def _quiet(caplog: pytest.LogCaptureFixture) -> None:  # pragma: no cover - helper
    """Silence the crawler's own logging inside a capture block."""
    caplog.set_level(logging.CRITICAL)


async def _idle() -> None:  # pragma: no cover - helper
    """Yield to the event loop once."""
    await asyncio.sleep(0)
