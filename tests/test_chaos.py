"""Chaos scenarios — break something, then verify the cluster comes back.

Each scenario names a failure a production cluster will actually meet, does
it to a real object graph, and asserts two things: that the cluster survives
it, and that it **recovers** once the fault clears. The second half is the
one that matters. Surviving a fault is table stakes; a system that survives a
Redis restart and then never reconnects has failed just as surely as one that
crashed, only later and less visibly.

Everything here is deterministic. Faults are injected by making a real
component fail in the way it really fails — a repository that raises the
error its adapter raises, a store that hides a subset of nodes, a peer that
takes longer than the transport's budget — and never by sleeping and hoping.
No test in this file asserts on elapsed time.

One modelling detail matters throughout. A crashed node stops *publishing*;
its wall clock keeps running, and when it comes back it publishes a current
timestamp. So a scenario advances the whole cluster's timeline and restricts
only who publishes (``run_cluster(nodes, publishing=survivors)``). Freezing
the crashed node's clock instead would have it return with a timestamp old
enough to read as stale forever, and the test would be measuring the harness.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from aiohttp import web

from crawler.bootstrap import CompositionRoot, build_composition_root
from crawler.bootstrap.lifecycle import GracefulShutdown
from crawler.core.config import MappingConfigSource
from crawler.core.domain import FailureState, ShutdownPhase
from crawler.core.exceptions import ForwardingUnavailableError, PersistenceError
from crawler.core.models import Heartbeat, QueueEntry
from crawler.core.value_objects import URL, DomainName, NodeID
from crawler.infrastructure.persistence import RedisConnectionProvider
from tests.adaptive_support import START
from tests.failure_support import (
    SUSPECT_AFTER,
    UNAVAILABLE_AFTER,
    ClusterNode,
    SharedStore,
    a_policy,
    run_cluster,
    sample_domains,
)


class BreakableStore(SharedStore):
    """A shared store whose reads and writes can be made to fail on demand.

    Extends the observation fake rather than replacing it, so a scenario gets
    the real publisher, monitor, detector, rebuilder, and coordinator and only
    the storage underneath them is unusual. The failures raised are
    :class:`PersistenceError`, which is exactly what the Redis adapters
    translate a connection loss into, so the code under test cannot tell this
    apart from the real thing.
    """

    def __init__(self) -> None:
        super().__init__()
        self.down = False
        self.read_failures = 0

    async def latest_for_all(self) -> tuple[Heartbeat, ...]:
        """Return every visible heartbeat, or fail while the store is down."""
        if self.down:
            self.read_failures += 1
            raise PersistenceError("redis unreachable")
        return await super().latest_for_all()

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Record a heartbeat, or fail while the store is down."""
        if self.down:
            raise PersistenceError("redis unreachable")
        await super().publish_heartbeat(heartbeat)

    def stop(self) -> None:
        """Take the store away, as a restart or a network partition would."""
        self.down = True

    def start(self) -> None:
        """Bring the store back, keeping whatever it held."""
        self.down = False

    def wipe(self) -> None:
        """Bring the store back empty, as a restart with no persistence would."""
        self.stored.clear()
        self.down = False


def a_cluster(store: SharedStore, size: int = 3, **policy: object) -> list[ClusterNode]:
    """Return ``size`` real node stacks sharing ``store``."""
    return [
        ClusterNode(f"node-{index}", store, policy=a_policy(**policy))  # type: ignore[arg-type]
        for index in range(size)
    ]


@pytest_asyncio.fixture
async def node(redis_provider: RedisConnectionProvider) -> AsyncIterator[CompositionRoot]:
    """Yield a real composition root over the in-process Redis."""
    built = build_composition_root(
        MappingConfigSource(
            {
                "CRAWLER_NODE_ID": "node-chaos",
                "CRAWLER_OBSERVABILITY_LISTEN_PORT": "0",
                "CRAWLER_FORWARDING_LISTEN_PORT": "0",
            }
        ),
        redis_provider=redis_provider,
    )
    try:
        yield built
    finally:
        await built.aclose()


class TestNodeCrash:
    """A node stops without warning and never says goodbye."""

    @pytest.mark.asyncio
    async def test_the_cluster_notices_and_rebuilds_without_it(self) -> None:
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        assert nodes[0].ring_nodes() == ("node-0", "node-1", "node-2")

        # A crash: the process stops, so it simply never publishes again and
        # its heartbeat lapses. Nothing is withdrawn and nobody is told.
        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes, publishing=survivors)

        assert survivors[0].detector.state_of(NodeID("node-2")) is FailureState.UNAVAILABLE
        assert survivors[0].ring_nodes() == ("node-0", "node-1")

    @pytest.mark.asyncio
    async def test_no_domain_is_orphaned_by_the_crash(self) -> None:
        store = SharedStore()
        nodes = a_cluster(store, size=4)
        await run_cluster(nodes)
        survivors = nodes[:3]
        store.silence("node-3")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes, publishing=survivors)

        for domain in sample_domains(300):
            owners = {node.ownership.owner_for(domain) for node in survivors}
            assert len(owners) == 1
            assert owners.pop() != NodeID("node-3")

    @pytest.mark.asyncio
    async def test_the_node_rejoins_when_it_comes_back(self) -> None:
        """Recovery needs no hand-off: it publishes again and is observed."""
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        survivors = nodes[:2]

        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes, publishing=survivors)
        assert survivors[0].ring_nodes() == ("node-0", "node-1")

        await run_cluster(nodes)
        assert survivors[0].ring_nodes() == ("node-0", "node-1", "node-2")

    @pytest.mark.asyncio
    async def test_a_clean_stop_is_seen_sooner_than_a_crash(self, node: CompositionRoot) -> None:
        """The whole point of withdrawing a heartbeat on the way out."""
        await node.heartbeat_publisher.publish()
        assert len(await node.heartbeat_repository.latest_for_all()) == 1

        report = await GracefulShutdown(node).shutdown()
        assert report.withdrew_heartbeat
        # A peer's very next observation sees nothing, rather than waiting
        # out the unavailability threshold.
        assert await node.heartbeat_repository.latest_for_all() == ()


class TestRedisRestart:
    """The coordination store goes away and comes back."""

    @pytest.mark.asyncio
    async def test_an_outage_concludes_nothing_about_the_cluster(self) -> None:
        """A failed read says nothing about the nodes it failed to read."""
        store = BreakableStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        before = nodes[0].ring_nodes()

        store.stop()
        for _ in range(UNAVAILABLE_AFTER + 2):
            for member in nodes:
                with pytest.raises(PersistenceError):
                    await member.recover()

        assert nodes[0].ring_nodes() == before
        assert nodes[0].detector.state_of(NodeID("node-1")) is FailureState.HEALTHY

    @pytest.mark.asyncio
    async def test_the_cluster_resumes_when_the_store_returns(self) -> None:
        store = BreakableStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)

        store.stop()
        for member in nodes:
            with pytest.raises(PersistenceError):
                await member.recover()

        store.start()
        await run_cluster(nodes)
        assert nodes[0].ring_nodes() == ("node-0", "node-1", "node-2")
        assert nodes[0].coordinator.health is not None
        assert nodes[0].coordinator.health.is_fully_healthy

    @pytest.mark.asyncio
    async def test_a_wiped_store_is_repopulated_by_the_nodes_themselves(self) -> None:
        """Membership is a fact the nodes re-assert, not one Redis must keep."""
        store = BreakableStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)

        store.wipe()
        assert store.stored == {}

        await run_cluster(nodes)
        assert nodes[0].ring_nodes() == ("node-0", "node-1", "node-2")

    @pytest.mark.asyncio
    async def test_a_node_stays_useful_through_the_outage(
        self, node: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """Degraded, not dead: it still holds work and still answers probes."""
        await node.frontier.enqueue(
            QueueEntry(url=URL("https://example.com/held"), discovered_at=START, depth=0)
        )
        await redis_provider.aclose()

        health = await node.health_monitor.health()
        assert not health.ok
        # Ownership is computed locally, so it survives the store entirely.
        node.ownership_service.register_node(NodeID("node-chaos"))
        assert node.ownership_service.owner_for(DomainName("example.com")) == NodeID("node-chaos")
        assert await node.frontier.size() == 1

    @pytest.mark.asyncio
    async def test_metrics_still_answer_during_the_outage(
        self, node: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """A scrape is most valuable exactly when something is broken."""
        await redis_provider.aclose()
        snapshot = await node.metrics_collector.collect()
        assert not snapshot.complete
        assert snapshot.value("frontier_depth") is not None
        assert snapshot.value("ring_size") is not None


class TestTemporaryPartition:
    """Two halves of a cluster that cannot see each other."""

    @pytest.mark.asyncio
    async def test_each_side_concludes_only_about_what_it_can_see(self) -> None:
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)

        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes)

        # The visible side evicts the hidden one, which is the only
        # conclusion available to it.
        assert nodes[0].ring_nodes() == ("node-0", "node-1")
        # And the hidden node keeps publishing perfectly.
        assert NodeID("node-2") in store.stored

    @pytest.mark.asyncio
    async def test_an_isolated_node_refuses_to_claim_the_whole_keyspace(self) -> None:
        """The split brain this design will not produce."""
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)

        isolated = nodes[2]
        store.partition("node-0", "node-1", "node-2")
        for _ in range(UNAVAILABLE_AFTER + 2):
            await run_cluster([isolated])

        assert isolated.ring_nodes() == ("node-0", "node-1", "node-2")
        cycle = isolated.coordinator.latest
        assert cycle is not None
        assert cycle.rebuild is not None
        assert cycle.rebuild.was_skipped

    @pytest.mark.asyncio
    async def test_healing_restores_one_view_of_the_cluster(self) -> None:
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes)
        assert nodes[0].ring_nodes() == ("node-0", "node-1")

        store.heal("node-2")
        await run_cluster(nodes)
        assert {member.ring_nodes() for member in nodes} == {("node-0", "node-1", "node-2")}

    @pytest.mark.asyncio
    async def test_ownership_agrees_again_after_healing(self) -> None:
        """No reconciliation step: the ring is a function of membership."""
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        before = {domain: nodes[0].ownership.owner_for(domain) for domain in sample_domains(200)}

        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes)
        store.heal("node-2")
        await run_cluster(nodes)

        after = {domain: nodes[0].ownership.owner_for(domain) for domain in sample_domains(200)}
        assert before == after


class TestSlowPeer:
    """A peer that answers, eventually, or not within the budget."""

    @pytest.mark.asyncio
    async def test_a_slow_peer_does_not_stall_the_sending_node(self) -> None:
        """The transport gives up on its own budget rather than waiting."""
        from tests.forwarding_support import a_client_for, an_envelope

        async def stall(_: web.Request) -> web.Response:
            await asyncio.sleep(5.0)
            raise AssertionError("the client should have given up long before this")

        app = web.Application()
        app.router.add_post("/enqueue", stall)
        runner = web.AppRunner(app, shutdown_timeout=0.1)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]

        client = a_client_for(
            f"http://127.0.0.1:{port}",
            max_retry_attempts=1,
            total_timeout_seconds=0.15,
            connect_timeout_seconds=0.15,
        )
        try:
            with pytest.raises(ForwardingUnavailableError):
                await client.send(an_envelope(NodeID("node-b")))
        finally:
            await client.aclose()
            await runner.cleanup()

    @pytest.mark.asyncio
    async def test_a_suspected_peer_keeps_its_domains_by_default(self) -> None:
        """Slowness is not failure, and reassigning on it would churn."""
        store = SharedStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        before = nodes[0].ring_nodes()

        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(nodes, publishing=survivors)

        assert survivors[0].detector.state_of(NodeID("node-2")) is FailureState.SUSPECTED
        assert survivors[0].ring_nodes() == before

    @pytest.mark.asyncio
    async def test_a_slow_site_slows_the_crawler_rather_than_the_reverse(
        self, node: CompositionRoot
    ) -> None:
        """A 429 storm is answered by backing off, not by giving up."""
        from crawler.core.domain import RateOutcome
        from crawler.core.models import RateFeedback

        policy = node.adaptive_rate_policy
        assert policy is not None
        site = DomainName("slow.example")
        before = policy.current_rate(site)

        for _ in range(6):
            policy.update_rate(site, RateFeedback(outcome=RateOutcome.THROTTLED, observed_at=START))

        after = policy.current_rate(site)
        assert after < before
        # And never to zero, which would drop the site from the crawl silently.
        assert after >= node.config.rate_limiter.minimum_requests_per_second

    @pytest.mark.asyncio
    async def test_the_crawler_speeds_back_up_when_the_site_recovers(
        self, node: CompositionRoot
    ) -> None:
        from crawler.core.domain import RateOutcome
        from crawler.core.models import RateFeedback

        policy = node.adaptive_rate_policy
        assert policy is not None
        site = DomainName("recovering.example")
        for _ in range(6):
            policy.update_rate(site, RateFeedback(outcome=RateOutcome.THROTTLED, observed_at=START))
        floor = policy.current_rate(site)

        for _ in range(60):
            policy.update_rate(
                site,
                RateFeedback(outcome=RateOutcome.SUCCESS, observed_at=START, latency_seconds=0.05),
            )
        assert policy.current_rate(site) > floor


class TestNetworkTimeout:
    """The store answers too slowly, or not at all."""

    @pytest.mark.asyncio
    async def test_an_observation_timeout_leaves_the_previous_view_intact(self) -> None:
        """Replacing a real observation with an empty one would evict everyone."""
        store = BreakableStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)
        observed = nodes[0].monitor.latest
        assert observed is not None
        assert observed.cluster_size == 3

        store.stop()
        with pytest.raises(PersistenceError):
            await nodes[0].recover()

        still = nodes[0].monitor.latest
        assert still is observed

    @pytest.mark.asyncio
    async def test_repeated_timeouts_never_accumulate_into_a_verdict(self) -> None:
        store = BreakableStore()
        nodes = a_cluster(store)
        await run_cluster(nodes)

        store.stop()
        for _ in range(UNAVAILABLE_AFTER * 3):
            with pytest.raises(PersistenceError):
                await nodes[0].recover()

        assert store.read_failures > 0
        assert nodes[0].detector.state_of(NodeID("node-1")) is FailureState.HEALTHY
        assert nodes[0].ring_nodes() == ("node-0", "node-1", "node-2")

    @pytest.mark.asyncio
    async def test_a_scheduler_tick_survives_a_failing_task(
        self, node: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """A background loop that died quietly would leave the node silent."""
        await redis_provider.aclose()
        scheduler = node.heartbeat_scheduler
        assert not await scheduler.tick()
        assert not await scheduler.tick()
        assert scheduler.failures == 2

    @pytest.mark.asyncio
    async def test_shutdown_completes_even_with_the_store_gone(
        self, node: CompositionRoot, redis_provider: RedisConnectionProvider
    ) -> None:
        """The phases after a failure are the ones that release resources."""
        await node.heartbeat_publisher.publish()
        await node.start_cluster_observation()
        await redis_provider.aclose()

        report = await GracefulShutdown(node).shutdown()
        assert not report.clean
        assert node.running_schedulers() == ()
        assert ShutdownPhase.CLOSING in report.completed_phases


class TestRecoveryIsAlwaysPossible:
    """Whatever went wrong, the way back is the same way in."""

    @pytest.mark.asyncio
    async def test_every_scenario_ends_with_one_agreed_ring(self) -> None:
        """Crash, partition, and store outage, in sequence, on one cluster."""
        store = BreakableStore()
        nodes = a_cluster(store, size=4)
        await run_cluster(nodes)

        # A node crashes.
        store.silence("node-3")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes, publishing=nodes[:3])
        assert nodes[0].ring_nodes() == ("node-0", "node-1", "node-2")

        # The store goes away and comes back.
        store.stop()
        for member in nodes[:3]:
            with pytest.raises(PersistenceError):
                await member.recover()
        store.start()
        await run_cluster(nodes, publishing=nodes[:3])

        # A partition, then healing.
        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes, publishing=nodes[:3])
        store.heal("node-2")

        # Everything comes back.
        await run_cluster(nodes)
        await run_cluster(nodes)
        rings = {member.ring_nodes() for member in nodes}
        assert rings == {("node-0", "node-1", "node-2", "node-3")}

        for domain in sample_domains(200):
            owners = {member.ownership.owner_for(domain) for member in nodes}
            assert len(owners) == 1
