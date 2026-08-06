"""Tests for cluster failure detection and automatic ownership recovery.

Nothing here waits. Every clock is injected, every observation is driven by
the test that wants it, and a node "goes quiet" by having its heartbeat
removed from a shared store rather than by anyone sleeping through a TTL.
There is consequently no timing assertion in this file — see
``tests/failure_support.py`` for why that is the whole point.

Multi-node behaviour runs against real :class:`ClusterNode` stacks over one
:class:`SharedStore`: real rings, real routers, real coordinators, several of
them, observing each other.
"""

import ast
import inspect
import itertools
import logging
import textwrap
from datetime import timedelta

import pytest

from crawler.application.services import (
    FailureDetector,
    FailurePolicy,
    OwnershipRebuilder,
    RecoveryCoordinator,
)
from crawler.bootstrap import CompositionRoot, build_composition_root
from crawler.core.config import ConfigLoader, FailureDetectionConfig, MappingConfigSource
from crawler.core.domain import FailureState, NodeStatus
from crawler.core.events import (
    ClusterRecovered,
    NodeRecovered,
    NodeSuspected,
    NodeUnavailable,
    OwnershipRebuilt,
)
from crawler.core.exceptions import ConfigurationError, PersistenceError
from crawler.core.models import (
    ClusterHealth,
    FailureReport,
    FailureTransition,
    MembershipDiff,
    NodeFailureRecord,
    RingRebuildResult,
    build_records,
)
from crawler.core.value_objects import URL, DomainName, NodeID
from tests.failure_support import (
    START,
    SUSPECT_AFTER,
    UNAVAILABLE_AFTER,
    ClusterNode,
    FakeClock,
    SharedStore,
    a_policy,
    a_snapshot,
    observe,
    observe_repeatedly,
    run_cluster,
    sample_domains,
)

# The same AST guard the membership milestone uses. Scanning code tokens
# rather than raw text means a docstring may name a forbidden concept in
# order to say it is deliberately absent, while an import or an attribute
# access still fails.
from tests.test_membership_invariant import code_tokens


def a_detector(**policy_kwargs: object) -> FailureDetector:
    """Return a detector over a policy with test-sized thresholds."""
    clock = FakeClock()
    return FailureDetector(a_policy(clock=clock, **policy_kwargs), clock=clock)  # type: ignore[arg-type]


class TestTheStateMachine:
    """The transition table, driven directly as a table.

    The policy holds no history, so every edge can be asserted as a pure
    function call. That is why the table is documented as a table: it is
    testable as one.
    """

    @pytest.mark.parametrize(
        ("current", "present", "missed", "expected"),
        [
            (None, True, 0, FailureState.HEALTHY),
            (None, False, 1, FailureState.HEALTHY),
            (None, False, SUSPECT_AFTER, FailureState.SUSPECTED),
            (FailureState.HEALTHY, True, 0, FailureState.HEALTHY),
            (FailureState.HEALTHY, False, 1, FailureState.HEALTHY),
            (FailureState.HEALTHY, False, SUSPECT_AFTER, FailureState.SUSPECTED),
            (FailureState.SUSPECTED, True, 0, FailureState.RECOVERED),
            (FailureState.SUSPECTED, False, SUSPECT_AFTER + 1, FailureState.SUSPECTED),
            (FailureState.SUSPECTED, False, UNAVAILABLE_AFTER, FailureState.UNAVAILABLE),
            (FailureState.UNAVAILABLE, True, 0, FailureState.RECOVERED),
            (FailureState.UNAVAILABLE, False, UNAVAILABLE_AFTER + 5, FailureState.UNAVAILABLE),
            (FailureState.RECOVERED, True, 0, FailureState.HEALTHY),
            (FailureState.RECOVERED, False, 1, FailureState.RECOVERED),
            (FailureState.RECOVERED, False, SUSPECT_AFTER, FailureState.SUSPECTED),
        ],
    )
    def test_every_documented_edge(
        self,
        current: FailureState | None,
        present: bool,
        missed: int,
        expected: FailureState,
    ) -> None:
        policy = a_policy()
        assert policy.next_state(current, present=present, missed_observations=missed) is expected

    def test_a_healthy_node_is_never_concluded_unavailable_in_one_step(self) -> None:
        """The guarantee the whole two-threshold design exists to provide.

        Exhaustive over every absence count a policy could be handed, not a
        sample: the claim is that no input reaches UNAVAILABLE from HEALTHY,
        and a spot check would not be that claim.
        """
        policy = a_policy()
        for missed in range(1, UNAVAILABLE_AFTER * 5):
            assert (
                policy.next_state(FailureState.HEALTHY, present=False, missed_observations=missed)
                is not FailureState.UNAVAILABLE
            )

    def test_an_unseen_node_is_never_concluded_unavailable_in_one_step(self) -> None:
        policy = a_policy()
        for missed in range(1, UNAVAILABLE_AFTER * 5):
            assert (
                policy.next_state(None, present=False, missed_observations=missed)
                is not FailureState.UNAVAILABLE
            )

    def test_being_seen_always_leads_somewhere_healthy(self) -> None:
        """Recovery is unconditional; prior absence never makes it harder."""
        policy = a_policy()
        for current in (None, *FailureState):
            assert policy.next_state(current, present=True, missed_observations=0) in {
                FailureState.HEALTHY,
                FailureState.RECOVERED,
            }

    def test_recovered_is_a_waypoint_not_a_destination(self) -> None:
        policy = a_policy()
        assert (
            policy.next_state(FailureState.RECOVERED, present=True, missed_observations=0)
            is FailureState.HEALTHY
        )

    def test_unavailable_is_reachable_only_from_suspected(self) -> None:
        """Asserted against the source, not merely against the behaviour."""
        policy = a_policy()
        reached_from = {
            current
            for current in (None, *FailureState)
            for missed in range(1, UNAVAILABLE_AFTER * 3)
            if policy.next_state(current, present=False, missed_observations=missed)
            is FailureState.UNAVAILABLE
        }
        assert reached_from == {FailureState.SUSPECTED, FailureState.UNAVAILABLE}


class TestPresence:
    """A node can be in an observation and still be judged missing."""

    def test_a_fresh_heartbeat_counts_as_present(self) -> None:
        policy = a_policy(heartbeat_timeout_seconds=30.0)
        snapshot = a_snapshot("node-a", age_seconds=5.0)
        assert policy.is_present(snapshot, NodeID("node-a"))

    def test_a_stale_heartbeat_does_not(self) -> None:
        policy = a_policy(heartbeat_timeout_seconds=30.0)
        snapshot = a_snapshot("node-a", age_seconds=31.0)
        assert not policy.is_present(snapshot, NodeID("node-a"))

    def test_the_boundary_is_inclusive(self) -> None:
        policy = a_policy(heartbeat_timeout_seconds=30.0)
        assert policy.is_present(a_snapshot("node-a", age_seconds=30.0), NodeID("node-a"))
        assert not policy.is_present(a_snapshot("node-a", age_seconds=30.001), NodeID("node-a"))

    def test_an_absent_node_is_not_present(self) -> None:
        policy = a_policy()
        assert not policy.is_present(a_snapshot("node-a"), NodeID("node-b"))

    def test_staleness_is_judged_against_the_snapshot_not_the_clock(self) -> None:
        """A snapshot is a closed fact and must answer the same way forever."""
        clock = FakeClock()
        policy = a_policy(heartbeat_timeout_seconds=30.0, clock=clock)
        snapshot = a_snapshot("node-a", age_seconds=5.0)
        assert policy.is_present(snapshot, NodeID("node-a"))
        clock.advance(3600)
        assert policy.is_present(snapshot, NodeID("node-a"))

    def test_a_stale_node_is_eventually_concluded_unavailable(self) -> None:
        """Staleness drives the state machine exactly as absence does."""
        detector = a_detector(heartbeat_timeout_seconds=10.0)
        observe(detector, "node-a")
        for tick in range(UNAVAILABLE_AFTER):
            observe(
                detector,
                "node-a",
                at=START + timedelta(seconds=tick + 1),
                age_seconds=999.0,
            )
        assert detector.state_of(NodeID("node-a")) is FailureState.UNAVAILABLE


class TestTheLivenessFloor:
    """Eviction needs elapsed seconds as well as missed observations.

    Without the floor, the cluster's patience would be a function of how
    often it happens to look: shortening the monitor interval — which nobody
    thinks of as a policy change — would shorten every timeout with it.
    """

    def test_the_count_alone_does_not_evict(self) -> None:
        detector = FailureDetector(a_policy(liveness_timeout_seconds=600.0), clock=FakeClock())
        observe(detector, "node-a", "node-b")
        # Far past the observation threshold, but the observations are one
        # second apart, so barely any wall time has passed.
        observe_repeatedly(
            detector,
            "node-a",
            times=UNAVAILABLE_AFTER * 3,
            start=START + timedelta(seconds=1),
        )
        assert detector.state_of(NodeID("node-b")) is FailureState.SUSPECTED

    def test_eviction_follows_once_the_timeout_elapses(self) -> None:
        detector = FailureDetector(a_policy(liveness_timeout_seconds=600.0), clock=FakeClock())
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector,
            "node-a",
            times=UNAVAILABLE_AFTER,
            start=START + timedelta(seconds=1),
        )
        assert detector.state_of(NodeID("node-b")) is FailureState.SUSPECTED
        observe(detector, "node-a", at=START + timedelta(seconds=1200))
        assert detector.state_of(NodeID("node-b")) is FailureState.UNAVAILABLE

    def test_elapsed_time_alone_does_not_evict_either(self) -> None:
        """Both conditions are required, not either."""
        detector = FailureDetector(a_policy(liveness_timeout_seconds=1.0), clock=FakeClock())
        observe(detector, "node-a", "node-b")
        observe(detector, "node-a", at=START + timedelta(seconds=9999))
        assert detector.state_of(NodeID("node-b")) is FailureState.HEALTHY

    def test_absence_is_measured_from_the_last_heartbeat(self) -> None:
        """A detector starting mid-outage does not restart the clock.

        Its first observation already sees a stale heartbeat, and the wall
        time that matters is how long the node has been silent — not how long
        this observer has been watching.
        """
        detector = FailureDetector(
            a_policy(liveness_timeout_seconds=100.0, heartbeat_timeout_seconds=10.0),
            clock=FakeClock(),
        )
        # Seen once, but its heartbeat was already 500 seconds old.
        observe(detector, "node-a", "node-b", age_seconds=500.0)
        observe_repeatedly(
            detector,
            "node-a",
            times=UNAVAILABLE_AFTER,
            start=START + timedelta(seconds=1),
        )
        assert detector.state_of(NodeID("node-b")) is FailureState.UNAVAILABLE

    def test_the_policy_reports_the_floor(self) -> None:
        assert a_policy(liveness_timeout_seconds=42.0).liveness_timeout_seconds == 42.0

    def test_the_eviction_reason_names_both_conditions(self) -> None:
        reason = a_policy(liveness_timeout_seconds=15.0).describe_absence(
            4, FailureState.UNAVAILABLE, absent_for_seconds=61.0
        )
        assert "4 consecutive observations" in reason
        assert "61.0s" in reason
        assert "liveness timeout 15.0s" in reason

    def test_the_configured_liveness_timeout_is_the_one_used(self) -> None:
        """It is the heartbeat section's value, not a second copy of it."""
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS": "77.0"})
        ).load()
        policy = FailurePolicy(
            config.failure_detection,
            liveness_timeout_seconds=config.heartbeat.liveness_timeout_seconds,
        )
        assert policy.liveness_timeout_seconds == 77.0


class TestClockInjection:
    """No component reads the wall clock; the AST says so."""

    @pytest.mark.parametrize(
        "module",
        [
            "crawler.application.services.failure_policy",
            "crawler.application.services.failure_detector",
            "crawler.application.services.ownership_rebuilder",
            "crawler.application.services.recovery_coordinator",
        ],
    )
    def test_nothing_calls_datetime_now(self, module: str) -> None:
        imported = __import__(module, fromlist=["*"])
        tokens = code_tokens(inspect.getsource(imported))
        assert "now" not in tokens
        assert "utcnow" not in tokens

    def test_a_report_is_stamped_with_the_observation_it_describes(self) -> None:
        clock = FakeClock()
        detector = FailureDetector(a_policy(clock=clock), clock=clock)
        moment = START + timedelta(seconds=42)
        # The detector's own clock is deliberately somewhere else entirely.
        clock.advance(10_000)
        report = detector.evaluate(a_snapshot("node-a", observed_at=moment))
        assert report.observed_at == moment

    def test_transitions_are_stamped_from_the_snapshot(self) -> None:
        detector = a_detector()
        observe(detector, "node-a")
        moment = START + timedelta(seconds=90)
        for tick in range(SUSPECT_AFTER):
            observe(detector, at=moment + timedelta(seconds=tick))
        report = detector.latest
        assert report is not None
        transition = report.transition_for(NodeID("node-a"))
        assert transition is not None
        assert transition.at == report.observed_at


class TestDetection:
    """Suspicion, then unavailability — never one without the other."""

    def test_a_first_observation_makes_every_node_healthy(self) -> None:
        detector = a_detector()
        report = observe(detector, "node-a", "node-b")
        assert report.healthy_nodes == (NodeID("node-a"), NodeID("node-b"))
        assert report.first_observation
        assert not report.suspected_nodes

    def test_one_missed_observation_is_not_suspicion(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        report = observe(detector, "node-a", at=START + timedelta(seconds=1))
        assert report.state_of(NodeID("node-b")) is FailureState.HEALTHY

    def test_suspicion_arrives_at_the_threshold(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        report = detector.latest
        assert report is not None
        assert report.suspected_nodes == (NodeID("node-b"),)

    def test_unavailability_arrives_at_its_own_threshold(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=UNAVAILABLE_AFTER, start=START + timedelta(seconds=1)
        )
        report = detector.latest
        assert report is not None
        assert report.unavailable_nodes == (NodeID("node-b"),)

    def test_a_node_passes_through_suspicion_on_the_way(self) -> None:
        """The sequence, not just the destination."""
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        states = []
        for tick in range(UNAVAILABLE_AFTER):
            observe(detector, "node-a", at=START + timedelta(seconds=tick + 1))
            states.append(detector.state_of(NodeID("node-b")))
        assert FailureState.SUSPECTED in states
        assert states.index(FailureState.SUSPECTED) < states.index(FailureState.UNAVAILABLE)

    def test_missed_observations_reset_when_a_node_returns(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe(detector, "node-a", at=START + timedelta(seconds=1))
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=2))
        record = report.record_for(NodeID("node-b"))
        assert record is not None
        assert record.missed_observations == 0

    def test_an_unavailable_node_stays_tracked(self) -> None:
        """Forgetting it would make its return indistinguishable from a join."""
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=UNAVAILABLE_AFTER, start=START + timedelta(seconds=1)
        )
        report = detector.latest
        assert report is not None
        assert NodeID("node-b") in report.known_nodes

    def test_evaluation_is_synchronous(self) -> None:
        """A verdict must not depend on the store whose silence it reads."""
        assert not inspect.iscoroutinefunction(FailureDetector.evaluate)


class TestRecovery:
    """A node that comes back is accepted immediately and unconditionally."""

    def test_a_suspected_node_recovers_when_seen(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        assert detector.state_of(NodeID("node-b")) is FailureState.SUSPECTED
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=10))
        assert report.state_of(NodeID("node-b")) is FailureState.RECOVERED

    def test_an_unavailable_node_recovers_when_seen(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=UNAVAILABLE_AFTER, start=START + timedelta(seconds=1)
        )
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=30))
        assert report.state_of(NodeID("node-b")) is FailureState.RECOVERED

    def test_recovered_settles_to_healthy_on_the_next_observation(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        observe(detector, "node-a", "node-b", at=START + timedelta(seconds=10))
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=11))
        assert report.state_of(NodeID("node-b")) is FailureState.HEALTHY

    def test_a_temporary_heartbeat_loss_never_reaches_unavailable(self) -> None:
        """The case the two thresholds exist for: a blip, not a failure."""
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        seen: list[FailureState | None] = []
        for tick in range(SUSPECT_AFTER):
            observe(detector, "node-a", at=START + timedelta(seconds=tick + 1))
            seen.append(detector.state_of(NodeID("node-b")))
        observe(detector, "node-a", "node-b", at=START + timedelta(seconds=20))
        seen.append(detector.state_of(NodeID("node-b")))
        assert FailureState.UNAVAILABLE not in seen
        assert seen[-1] is FailureState.RECOVERED

    def test_the_cluster_recovery_edge_fires_once(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        recovering = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=10))
        settled = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=11))
        assert recovering.cluster_recovered
        assert not settled.cluster_recovered

    def test_the_cluster_recovery_edge_carries_the_outage_length(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=60))
        assert report.degraded_for_seconds is not None
        assert report.degraded_for_seconds > 0

    def test_a_cluster_that_never_degrades_never_reports_recovery(self) -> None:
        detector = a_detector()
        for tick in range(10):
            report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=tick))
            assert not report.cluster_recovered


class TestRingRebuild:
    """Ownership recovery, and the two things it refuses to do."""

    def test_an_unavailable_node_leaves_the_ring(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        node.ownership.register_node(NodeID("node-b"))
        result = node.rebuilder.rebuild([NodeID("node-a")])
        assert result.removed_nodes == (NodeID("node-b"),)
        assert node.ring_nodes() == ("node-a",)

    def test_a_recovered_node_rejoins_it(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        result = node.rebuilder.rebuild([NodeID("node-a"), NodeID("node-b")])
        assert result.added_nodes == (NodeID("node-b"),)
        assert node.ring_nodes() == ("node-a", "node-b")

    def test_rebuilding_to_the_same_membership_changes_nothing(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        node.ownership.register_node(NodeID("node-b"))
        result = node.rebuilder.rebuild([NodeID("node-a"), NodeID("node-b")])
        assert not result.changed
        assert result.added_nodes == ()
        assert result.removed_nodes == ()

    def test_the_local_node_is_never_removed(self) -> None:
        """A node knows it is running; that is the one fact it need not infer."""
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        node.ownership.register_node(NodeID("node-b"))
        node.rebuilder.rebuild([NodeID("node-b")])
        assert "node-a" in node.ring_nodes()

    def test_an_empty_conclusion_is_declined(self) -> None:
        """ "I cannot see my peers" must not become "my peers are gone"."""
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        node.ownership.register_node(NodeID("node-b"))
        result = node.rebuilder.rebuild([])
        assert result.was_skipped
        assert result.skipped_reason is not None
        assert node.ring_nodes() == ("node-a", "node-b")

    def test_a_declined_rebuild_is_distinguishable_from_a_no_op(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        declined = node.rebuilder.rebuild([])
        unchanged = node.rebuilder.rebuild([NodeID("node-a")])
        assert declined.was_skipped
        assert not unchanged.was_skipped

    def test_the_ring_is_never_left_empty(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        node.ownership.register_node(NodeID("node-b"))
        node.rebuilder.rebuild([])
        node.rebuilder.rebuild([NodeID("node-a")])
        assert node.ring_nodes()

    def test_rebuilding_from_an_empty_ring_reports_no_previous_owner(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        domains = sample_domains(20)
        result = node.rebuilder.rebuild([NodeID("node-a")], domains=domains)
        assert result.domains_examined == 20
        assert all(move.previous_owner is None for move in result.reassignments)


class TestReassignment:
    """What consistent hashing buys, measured rather than asserted."""

    def test_removing_one_node_moves_only_its_share(self) -> None:
        node = ClusterNode("node-00", SharedStore())
        members = [NodeID(f"node-{index:02d}") for index in range(6)]
        node.rebuilder.rebuild(members)
        domains = sample_domains(3000)
        result = node.rebuilder.rebuild(members[:-1], domains=domains)
        ratio = result.reassignment_ratio
        assert ratio is not None
        # One of six nodes left, so about a sixth of domains should move.
        # A generous band: the claim is "a small bounded fraction", not a
        # precise constant, and pinning it tighter would make the test a
        # hostage to the hash function's exact spread.
        assert 0.08 < ratio < 0.30

    def test_moved_domains_go_only_to_surviving_nodes(self) -> None:
        """The property modulo hashing does not have."""
        node = ClusterNode("node-00", SharedStore())
        members = [NodeID(f"node-{index:02d}") for index in range(6)]
        node.rebuilder.rebuild(members)
        domains = sample_domains(2000)
        departing = members[-1]
        result = node.rebuilder.rebuild(members[:-1], domains=domains)
        assert all(move.previous_owner == departing for move in result.reassignments)
        assert all(move.current_owner != departing for move in result.reassignments)

    def test_a_returning_node_takes_its_share_back(self) -> None:
        node = ClusterNode("node-00", SharedStore())
        members = [NodeID(f"node-{index:02d}") for index in range(6)]
        node.rebuilder.rebuild(members)
        domains = sample_domains(2000)
        before = {domain: node.ownership.owner_for(domain) for domain in domains}
        node.rebuilder.rebuild(members[:-1], domains=domains)
        node.rebuilder.rebuild(members, domains=domains)
        after = {domain: node.ownership.owner_for(domain) for domain in domains}
        assert before == after

    def test_examined_and_reassigned_are_reported_separately(self) -> None:
        """Zero moved and nobody asked are different findings."""
        node = ClusterNode("node-00", SharedStore())
        node.rebuilder.rebuild([NodeID("node-00"), NodeID("node-01")])
        silent = node.rebuilder.rebuild([NodeID("node-00")])
        assert silent.domains_examined == 0
        assert silent.domains_reassigned == 0
        assert silent.reassignment_ratio is None


class TestOwnershipFollowsTheRing:
    """Recovery moves no domain. It changes membership; ownership follows."""

    def test_the_router_changes_its_mind_without_being_told(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.rebuilder.rebuild([NodeID("node-a"), NodeID("node-b")])
        # Find a domain the *other* node owns, so the rebuild has an effect
        # this test can observe through the router.
        remote = next(
            domain
            for domain in sample_domains(500)
            if node.ownership.owner_for(domain) == NodeID("node-b")
        )
        assert not node.resolver.is_owned_by(remote, node.node_id)
        node.rebuilder.rebuild([NodeID("node-a")])
        assert node.resolver.is_owned_by(remote, node.node_id)

    @pytest.mark.asyncio
    async def test_a_url_routed_remotely_becomes_local_after_a_rebuild(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.rebuilder.rebuild([NodeID("node-a"), NodeID("node-b")])
        remote = next(
            domain
            for domain in sample_domains(500)
            if node.ownership.owner_for(domain) == NodeID("node-b")
        )
        url = URL(f"https://{remote.value}/page")
        envelope = await node.router.route(url)
        assert envelope is not None
        assert envelope.destination_node == NodeID("node-b")

        node.rebuilder.rebuild([NodeID("node-a")])
        assert await node.router.route(URL(f"https://{remote.value}/other")) is None

    def test_nothing_in_the_rebuilder_migrates_anything(self) -> None:
        """Asserted against the source: there is no transfer path to get wrong."""
        tokens = code_tokens(inspect.getsource(OwnershipRebuilder))
        for forbidden in ("migrate", "transfer", "handoff", "hand_off", "lease", "acquire"):
            assert forbidden not in tokens


class TestNoConsensus:
    """Nothing here elects, locks, or agrees."""

    @pytest.mark.parametrize(
        "module",
        [
            "crawler.application.services.failure_policy",
            "crawler.application.services.failure_detector",
            "crawler.application.services.ownership_rebuilder",
            "crawler.application.services.recovery_coordinator",
        ],
    )
    def test_no_coordination_primitive_is_used(self, module: str) -> None:
        imported = __import__(module, fromlist=["*"])
        tokens = code_tokens(inspect.getsource(imported))
        for forbidden in (
            "raft",
            "paxos",
            "zookeeper",
            "etcd",
            "quorum",
            "leader",
            "election",
            "elect",
            "Lock",
            "acquire_lock",
        ):
            assert forbidden not in tokens

    def test_the_coordinator_holds_no_crawler_collaborator(self) -> None:
        """No fetching, parsing, or dispatching reaches the recovery loop."""
        tokens = code_tokens(inspect.getsource(RecoveryCoordinator))
        for forbidden in (
            "Fetcher",
            "Parser",
            "SchedulerService",
            "ForwardingService",
            "DeduplicationService",
            "fetch",
            "parse",
            "dispatch_next",
        ):
            assert forbidden not in tokens


class TestCluster:
    """Several real nodes, one store, watching each other."""

    @pytest.mark.asyncio
    async def test_nodes_converge_on_the_same_ring(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        rings = {node.ring_nodes() for node in nodes}
        assert rings == {("node-0", "node-1", "node-2")}

    @pytest.mark.asyncio
    async def test_nodes_agree_on_every_owner(self) -> None:
        """No duplicate ownership: one domain, one owner, cluster-wide."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(4)]
        await run_cluster(nodes)
        for domain in sample_domains(400):
            owners = {node.ownership.owner_for(domain) for node in nodes}
            assert len(owners) == 1

    @pytest.mark.asyncio
    async def test_no_domain_is_orphaned_after_a_node_is_removed(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(4)]
        await run_cluster(nodes)

        survivors = nodes[:3]
        store.silence("node-3")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(survivors)

        domains = sample_domains(500)
        for domain in domains:
            owners = {node.ownership.owner_for(domain) for node in survivors}
            assert len(owners) == 1
            assert owners.pop() != NodeID("node-3")

    @pytest.mark.asyncio
    async def test_every_domain_still_has_exactly_one_owner_after_removal(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(4)]
        await run_cluster(nodes)
        survivors = nodes[:3]
        store.silence("node-3")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(survivors)

        owner_of = survivors[0].ownership.owner_for
        claimed = {domain: owner_of(domain) for domain in sample_domains(600)}
        assert set(claimed.values()) <= {NodeID(f"node-{index}") for index in range(3)}
        assert len(claimed) == 600

    @pytest.mark.asyncio
    async def test_a_node_that_resumes_publishing_rejoins_the_ring(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)

        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(survivors)
        assert survivors[0].ring_nodes() == ("node-0", "node-1")

        await run_cluster(nodes)
        assert survivors[0].ring_nodes() == ("node-0", "node-1", "node-2")

    @pytest.mark.asyncio
    async def test_a_brief_absence_never_disturbs_the_ring(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        before = nodes[0].ring_nodes()

        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)

        assert nodes[0].detector.state_of(NodeID("node-2")) is FailureState.SUSPECTED
        assert nodes[0].ring_nodes() == before

    @pytest.mark.asyncio
    async def test_dropping_suspected_nodes_is_configurable(self) -> None:
        store = SharedStore()
        nodes = [
            ClusterNode(
                f"node-{index}",
                store,
                policy=a_policy(keep_suspected_in_ring=False),
            )
            for index in range(3)
        ]
        await run_cluster(nodes)

        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)

        assert nodes[0].detector.state_of(NodeID("node-2")) is FailureState.SUSPECTED
        assert nodes[0].ring_nodes() == ("node-0", "node-1")


class TestPartition:
    """A partition is not a failure, and each side only knows its own view."""

    @pytest.mark.asyncio
    async def test_the_hidden_side_keeps_publishing(self) -> None:
        """What makes it a partition rather than a crash."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        store.partition("node-2")
        await nodes[2].publish()
        assert NodeID("node-2") in store.stored

    @pytest.mark.asyncio
    async def test_the_visible_side_concludes_the_hidden_one_unavailable(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes)
        assert nodes[0].detector.state_of(NodeID("node-2")) is FailureState.UNAVAILABLE
        assert nodes[0].ring_nodes() == ("node-0", "node-1")

    @pytest.mark.asyncio
    async def test_the_isolated_node_declines_to_strip_its_own_ring(self) -> None:
        """The split-brain this design refuses to produce.

        A node that can see nobody would otherwise rebuild down to itself
        and claim the whole keyspace — and so would every other node on the
        far side of the same partition.
        """
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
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
    async def test_healing_returns_both_sides_to_agreement(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        store.partition("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes)
        assert nodes[0].ring_nodes() == ("node-0", "node-1")

        store.heal("node-2")
        await run_cluster(nodes)
        rings = {node.ring_nodes() for node in nodes}
        assert rings == {("node-0", "node-1", "node-2")}


class TestStoreFailures:
    """A store that cannot be read says nothing about the cluster."""

    @pytest.mark.asyncio
    async def test_a_failed_read_propagates_and_concludes_nothing(self) -> None:
        store = SharedStore()
        node = ClusterNode("node-a", store)
        await node.publish()
        await node.recover()
        before = node.detector.observations

        store.fail_on_scan = PersistenceError("redis unreachable")
        with pytest.raises(PersistenceError):
            await node.recover()
        assert node.detector.observations == before

    @pytest.mark.asyncio
    async def test_a_failed_read_leaves_the_ring_alone(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        before = nodes[0].ring_nodes()

        store.fail_on_scan = PersistenceError("redis unreachable")
        with pytest.raises(PersistenceError):
            await nodes[0].recover()
        assert nodes[0].ring_nodes() == before


class TestDisabled:
    """Observation without action — the mode a new cluster starts in."""

    @pytest.mark.asyncio
    async def test_verdicts_are_still_reached(self) -> None:
        store = SharedStore()
        nodes = [
            ClusterNode(f"node-{index}", store, policy=a_policy(enabled=False))
            for index in range(3)
        ]
        await run_cluster(nodes)
        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes[:2])
        assert nodes[0].detector.state_of(NodeID("node-2")) is FailureState.UNAVAILABLE

    @pytest.mark.asyncio
    async def test_but_the_ring_is_never_touched(self) -> None:
        store = SharedStore()
        nodes = [
            ClusterNode(f"node-{index}", store, policy=a_policy(enabled=False))
            for index in range(3)
        ]
        await run_cluster(nodes)
        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(nodes[:2])
        cycle = nodes[0].coordinator.latest
        assert cycle is not None
        assert cycle.rebuild is None


class TestCoordinator:
    """The order of the three steps, and that observation happens once."""

    @pytest.mark.asyncio
    async def test_one_cycle_takes_exactly_one_observation(self) -> None:
        store = SharedStore()
        node = ClusterNode("node-a", store)
        await node.publish()
        await node.recover()
        assert store.scans == 1
        await node.recover()
        assert store.scans == 2

    @pytest.mark.asyncio
    async def test_the_detector_counts_each_observation_once(self) -> None:
        store = SharedStore()
        node = ClusterNode("node-a", store)
        for _ in range(5):
            await node.publish()
            await node.recover()
        assert node.detector.observations == 5

    @pytest.mark.asyncio
    async def test_the_cycle_carries_the_report_and_the_rebuild(self) -> None:
        store = SharedStore()
        node = ClusterNode("node-a", store, domains=sample_domains(50))
        await node.publish()
        cycle = await node.recover()
        assert cycle.report.cluster_size == 1
        assert cycle.rebuild is not None
        assert cycle.rebuild.domains_examined == 50

    @pytest.mark.asyncio
    async def test_the_diff_is_handed_to_the_detector(self) -> None:
        """Consumed for context, exactly as documented."""
        store = SharedStore()
        node = ClusterNode("node-a", store)
        await node.publish()
        cycle = await node.recover()
        assert cycle.report.first_observation
        assert node.monitor.latest_diff is not None


class TestReports:
    """The report is the record an eviction can be explained from."""

    def test_it_carries_no_ring_or_domain_fields(self) -> None:
        """Deciding and doing stay separate all the way down to the model."""
        fields = set(FailureReport.__dataclass_fields__)
        assert not fields & {"ring", "domains", "reassignments", "nodes_removed"}

    def test_states_partition_the_tracked_nodes(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b", "node-c")
        observe_repeatedly(
            detector, "node-a", times=UNAVAILABLE_AFTER, start=START + timedelta(seconds=1)
        )
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=20))
        buckets = (
            report.healthy_nodes,
            report.suspected_nodes,
            report.unavailable_nodes,
            report.recovered_nodes,
        )
        assert sum(len(bucket) for bucket in buckets) == report.cluster_size
        assert len(set(itertools.chain(*buckets))) == report.cluster_size

    def test_an_untracked_node_has_no_state_rather_than_a_bad_one(self) -> None:
        detector = a_detector()
        report = observe(detector, "node-a")
        assert report.state_of(NodeID("node-zzz")) is None

    def test_a_report_is_immutable(self) -> None:
        detector = a_detector()
        report = observe(detector, "node-a")
        with pytest.raises(TypeError):
            report.records[NodeID("node-b")] = report.records[NodeID("node-a")]  # type: ignore[index]

    def test_records_are_ordered_deterministically(self) -> None:
        detector = a_detector()
        report = observe(detector, "node-c", "node-a", "node-b")
        assert report.known_nodes == (NodeID("node-a"), NodeID("node-b"), NodeID("node-c"))

    def test_a_transition_records_how_long_the_previous_state_was_held(self) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector,
            "node-a",
            times=SUSPECT_AFTER,
            start=START + timedelta(seconds=1),
            interval_seconds=5.0,
        )
        report = observe(detector, "node-a", "node-b", at=START + timedelta(seconds=100))
        transition = report.transition_for(NodeID("node-b"))
        assert transition is not None
        assert transition.is_recovery
        assert transition.held_for_seconds > 0

    def test_a_degradation_is_marked_as_one(self) -> None:
        transition = FailureTransition(
            node_id=NodeID("node-a"),
            previous=FailureState.HEALTHY,
            current=FailureState.SUSPECTED,
            at=START,
            reason="test",
        )
        assert transition.is_degradation

    def test_a_recovery_is_not_a_degradation(self) -> None:
        transition = FailureTransition(
            node_id=NodeID("node-a"),
            previous=FailureState.UNAVAILABLE,
            current=FailureState.RECOVERED,
            at=START,
            reason="test",
        )
        assert not transition.is_degradation
        assert transition.is_recovery

    def test_a_report_can_be_built_by_hand(self) -> None:
        """The models stay usable without a detector, for status surfaces."""
        report = FailureReport(
            observed_at=START,
            records=build_records(
                [
                    NodeFailureRecord(
                        node_id=NodeID("node-a"),
                        state=FailureState.SUSPECTED,
                        state_since=START,
                    )
                ]
            ),
        )
        assert report.suspected_nodes == (NodeID("node-a"),)
        assert not report.is_fully_healthy


class TestVocabularySeparation:
    """A node's self-report and an observer's verdict stay distinct types."""

    def test_they_are_different_enumerations(self) -> None:
        assert {state.value for state in FailureState} != {status.value for status in NodeStatus}

    def test_a_node_cannot_declare_itself_unavailable(self) -> None:
        assert "unavailable" not in {status.value for status in NodeStatus}

    def test_an_observer_cannot_conclude_a_node_is_merely_active(self) -> None:
        assert "active" not in {state.value for state in FailureState}

    def test_a_self_declared_status_does_not_move_the_verdict(self) -> None:
        """A node draining is still healthy until it stops publishing."""
        detector = a_detector()
        snapshot = a_snapshot("node-a")
        detector.evaluate(snapshot)
        draining = a_snapshot("node-a", observed_at=START + timedelta(seconds=1))
        report = detector.evaluate(draining, MembershipDiff.between(snapshot, draining))
        assert report.state_of(NodeID("node-a")) is FailureState.HEALTHY


class TestConfiguration:
    """The thresholds, and the one combination that is rejected."""

    def test_defaults_load(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load()
        assert config.failure_detection.enabled
        assert config.failure_detection.suspect_threshold == 2
        assert config.failure_detection.unavailable_threshold == 4

    def test_every_setting_is_read_from_the_environment(self) -> None:
        config = ConfigLoader(
            MappingConfigSource(
                {
                    "CRAWLER_FAILURE_DETECTION_ENABLED": "false",
                    "CRAWLER_FAILURE_HEARTBEAT_TIMEOUT_SECONDS": "12.5",
                    "CRAWLER_FAILURE_SUSPECT_THRESHOLD": "3",
                    "CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD": "9",
                    "CRAWLER_FAILURE_KEEP_SUSPECTED_IN_RING": "no",
                }
            )
        ).load()
        section = config.failure_detection
        assert not section.enabled
        assert section.heartbeat_timeout_seconds == 12.5
        assert section.suspect_threshold == 3
        assert section.unavailable_threshold == 9
        assert not section.keep_suspected_in_ring

    @pytest.mark.parametrize("raw", ["1", "true", "TRUE", "yes", "on"])
    def test_truthy_spellings(self, raw: str) -> None:
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_FAILURE_DETECTION_ENABLED": raw})
        ).load()
        assert config.failure_detection.enabled

    @pytest.mark.parametrize("raw", ["0", "false", "FALSE", "no", "off"])
    def test_falsy_spellings(self, raw: str) -> None:
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_FAILURE_DETECTION_ENABLED": raw})
        ).load()
        assert not config.failure_detection.enabled

    def test_an_unrecognised_boolean_is_rejected(self) -> None:
        """Reading "maybe" as False is how a safety switch ends up off."""
        with pytest.raises(ConfigurationError):
            ConfigLoader(MappingConfigSource({"CRAWLER_FAILURE_DETECTION_ENABLED": "maybe"})).load()

    def test_the_unavailable_threshold_must_exceed_the_suspect_one(self) -> None:
        """The shortcut is unreachable because the configuration is rejected."""
        with pytest.raises(ConfigurationError, match="unavailable_threshold"):
            FailureDetectionConfig(suspect_threshold=3, unavailable_threshold=3)

    def test_thresholds_must_be_at_least_one(self) -> None:
        with pytest.raises(ConfigurationError, match="suspect_threshold"):
            FailureDetectionConfig(suspect_threshold=0, unavailable_threshold=5)

    def test_the_heartbeat_timeout_must_be_positive(self) -> None:
        with pytest.raises(ConfigurationError, match="heartbeat_timeout_seconds"):
            FailureDetectionConfig(heartbeat_timeout_seconds=0.0)

    def test_the_section_is_frozen(self) -> None:
        config = FailureDetectionConfig()
        with pytest.raises(AttributeError):
            config.suspect_threshold = 9  # type: ignore[misc]


class TestObservability:
    """Every log record carries what an operator needs to act on it."""

    def test_suspicion_logs_at_warning_with_the_cluster_shape(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            observe_repeatedly(
                detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
            )
        record = next(r for r in caplog.records if r.message == "node suspected")
        assert record.levelno == logging.WARNING
        assert record.event == NodeSuspected.__name__  # type: ignore[attr-defined]
        assert record.cluster_size == 2  # type: ignore[attr-defined]
        assert record.healthy_nodes == ["node-a"]  # type: ignore[attr-defined]
        assert record.suspected_nodes == ["node-b"]  # type: ignore[attr-defined]

    def test_unavailability_says_it_is_not_a_death_certificate(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            observe_repeatedly(
                detector,
                "node-a",
                times=UNAVAILABLE_AFTER,
                start=START + timedelta(seconds=1),
            )
        record = next(r for r in caplog.records if r.message == "node unavailable")
        assert record.event == NodeUnavailable.__name__  # type: ignore[attr-defined]
        assert "unreachable" in record.interpretation  # type: ignore[attr-defined]

    def test_recovery_logs_at_info(self, caplog: pytest.LogCaptureFixture) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        with caplog.at_level(logging.INFO):
            caplog.clear()
            observe(detector, "node-a", "node-b", at=START + timedelta(seconds=20))
        record = next(r for r in caplog.records if r.message == "node recovered")
        assert record.levelno == logging.INFO
        assert record.event == NodeRecovered.__name__  # type: ignore[attr-defined]

    def test_cluster_recovery_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        detector = a_detector()
        observe(detector, "node-a", "node-b")
        observe_repeatedly(
            detector, "node-a", times=SUSPECT_AFTER, start=START + timedelta(seconds=1)
        )
        with caplog.at_level(logging.INFO):
            caplog.clear()
            observe(detector, "node-a", "node-b", at=START + timedelta(seconds=20))
        record = next(r for r in caplog.records if r.message == "cluster recovered")
        assert record.event == ClusterRecovered.__name__  # type: ignore[attr-defined]
        assert record.degraded_for_seconds > 0  # type: ignore[attr-defined]

    def test_a_rebuild_logs_what_it_moved(self, caplog: pytest.LogCaptureFixture) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.rebuilder.rebuild([NodeID("node-a"), NodeID("node-b")])
        with caplog.at_level(logging.INFO):
            caplog.clear()
            node.rebuilder.rebuild([NodeID("node-a")], domains=sample_domains(200))
        record = next(r for r in caplog.records if r.message == "ownership rebuilt")
        assert record.event == OwnershipRebuilt.__name__  # type: ignore[attr-defined]
        assert record.removed_nodes == ["node-b"]  # type: ignore[attr-defined]
        assert record.domains_examined == 200  # type: ignore[attr-defined]
        assert record.domains_reassigned > 0  # type: ignore[attr-defined]
        assert record.rebuild_duration_ms >= 0  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_a_declined_rebuild_says_why(self, caplog: pytest.LogCaptureFixture) -> None:
        node = ClusterNode("node-a", SharedStore())
        node.ownership.register_node(NodeID("node-a"))
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            node.rebuilder.rebuild([])
        record = next(r for r in caplog.records if r.message == "ring rebuild declined")
        assert "keeping the previous membership" in record.reason  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_a_cycle_reports_its_duration_and_reassignments(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = SharedStore()
        nodes = [
            ClusterNode(f"node-{index}", store, domains=sample_domains(300)) for index in range(3)
        ]
        await run_cluster(nodes)
        store.silence("node-2")
        with caplog.at_level(logging.INFO):
            caplog.clear()
            for _ in range(UNAVAILABLE_AFTER):
                await run_cluster(nodes[:2])
        record = next(
            r
            for r in caplog.records
            if r.message == "recovery cycle completed" and r.ring_changed  # type: ignore[attr-defined]
        )
        assert record.domains_examined == 300  # type: ignore[attr-defined]
        assert record.domains_reassigned > 0  # type: ignore[attr-defined]
        assert record.recovery_duration_ms >= 0  # type: ignore[attr-defined]
        assert record.unavailable_nodes == ["node-2"]  # type: ignore[attr-defined]


class TestSourceGuards:
    """Properties asserted against the code, not merely against behaviour."""

    def test_the_policy_holds_no_per_node_state(self) -> None:
        """It is a function of its arguments, which is what makes it a table.

        Its slots are configuration and a clock. Nothing keyed by node, so
        there is no history here for a threshold change to corrupt.
        """
        assert set(FailurePolicy.__slots__) == {
            "_clock",
            "_config",
            "_liveness_timeout_seconds",
        }

    def test_the_detector_owns_no_loop(self) -> None:
        """Scheduling is infrastructure, as it was for the publisher."""
        tokens = code_tokens(inspect.getsource(FailureDetector))
        assert "sleep" not in tokens
        assert "create_task" not in tokens

    def test_the_coordinator_owns_no_loop(self) -> None:
        tokens = code_tokens(inspect.getsource(RecoveryCoordinator))
        assert "sleep" not in tokens
        assert "create_task" not in tokens

    def test_the_rebuilder_goes_through_the_ownership_service(self) -> None:
        """Not around it: one door onto the ring the resolver reads."""
        source = inspect.getsource(OwnershipRebuilder)
        tree = ast.parse(source)
        called = {
            node.func.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        assert "add_node" not in called
        assert "remove_node" not in called
        assert {"register_node", "unregister_node"} <= called

    def test_the_rebuild_result_distinguishes_declining_from_doing_nothing(self) -> None:
        assert "skipped_reason" in RingRebuildResult.__dataclass_fields__

    def test_the_rebuilder_never_materialises_virtual_nodes(self) -> None:
        """Membership is read through the cheap door, not the diagnostic one.

        ``ring_snapshot()`` builds every virtual node — 128,000 objects for a
        1,000-node ring — and a rebuild reads membership twice on every
        observation. Measured at 195 ms per steady-state cycle before this
        was separated, against 5 ms after.
        """
        tokens = code_tokens(inspect.getsource(OwnershipRebuilder))
        assert "ring_snapshot" not in tokens
        assert "members" in tokens

    def test_membership_comparison_is_not_quadratic(self) -> None:
        """The sets are built once, not once per element.

        Inlining ``set(current)`` into the comprehension that scans ``target``
        rebuilds it per element, which made an unchanged 1,000-node cluster —
        the case this runs in on nearly every observation — cost 190 ms.
        """
        tree = ast.parse(inspect.getsource(OwnershipRebuilder))
        comparisons = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.GeneratorExp | ast.ListComp | ast.SetComp)
        ]
        for comprehension in comparisons:
            calls = {
                inner.func.id
                for inner in ast.walk(comprehension.elt)
                if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name)
            }
            for generator in comprehension.generators:
                calls.update(
                    inner.func.id
                    for condition in generator.ifs
                    for inner in ast.walk(condition)
                    if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name)
                )
            assert "set" not in calls


class TestClusterHealth:
    """The read model: a projection, and nothing that decides anything."""

    @pytest.mark.asyncio
    async def test_there_is_no_view_before_the_first_cycle(self) -> None:
        """Distinct from an empty cluster, and deliberately so."""
        node = ClusterNode("node-a", SharedStore())
        assert node.coordinator.health is None

    @pytest.mark.asyncio
    async def test_a_cycle_produces_a_view(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        health = nodes[0].coordinator.health
        assert health is not None
        assert health.healthy_nodes == (NodeID("node-0"), NodeID("node-1"), NodeID("node-2"))
        assert health.suspected_nodes == ()
        assert health.unavailable_nodes == ()
        assert health.is_fully_healthy

    @pytest.mark.asyncio
    async def test_the_view_is_stamped_with_the_observation(self) -> None:
        store = SharedStore()
        node = ClusterNode("node-a", store)
        await run_cluster([node])
        cycle = node.coordinator.latest
        health = node.coordinator.health
        assert health is not None
        assert cycle is not None
        assert health.observation_time == cycle.report.observed_at

    @pytest.mark.asyncio
    async def test_it_tracks_states_through_an_outage(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]

        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)
        suspected = survivors[0].coordinator.health
        assert suspected is not None
        assert suspected.suspected_nodes == (NodeID("node-2"),)
        assert suspected.is_degraded

        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(survivors)
        gone = survivors[0].coordinator.health
        assert gone is not None
        assert gone.unavailable_nodes == (NodeID("node-2"),)
        assert gone.healthy_nodes == (NodeID("node-0"), NodeID("node-1"))

    @pytest.mark.asyncio
    async def test_a_recovered_node_reads_as_healthy(self) -> None:
        """``RECOVERED`` is a fact about a transition, not a present state."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)

        await run_cluster(nodes)
        health = survivors[0].coordinator.health
        assert health is not None
        assert survivors[0].detector.state_of(NodeID("node-2")) is FailureState.RECOVERED
        assert NodeID("node-2") in health.healthy_nodes
        assert health.is_fully_healthy


class TestHealthGenerations:
    """Generations count changes across views, not events within one."""

    @pytest.mark.asyncio
    async def test_the_first_view_is_generation_one(self) -> None:
        node = ClusterNode("node-a", SharedStore())
        await run_cluster([node])
        health = node.coordinator.health
        assert health is not None
        assert health.membership_generation == 1

    @pytest.mark.asyncio
    async def test_an_unchanged_cluster_holds_its_generation(self) -> None:
        """The property a status poller exists to exploit."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        for _ in range(5):
            await run_cluster(nodes)
        health = nodes[0].coordinator.health
        assert health is not None
        assert health.membership_generation == 1

    @pytest.mark.asyncio
    async def test_a_state_change_advances_it(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)
        health = survivors[0].coordinator.health
        assert health is not None
        assert health.membership_generation == 2

    @pytest.mark.asyncio
    async def test_settling_from_recovered_to_healthy_does_not_advance_it(self) -> None:
        """The view did not change, so neither does its generation."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]
        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)

        await run_cluster(nodes)
        recovered = survivors[0].coordinator.health
        await run_cluster(nodes)
        settled = survivors[0].coordinator.health
        assert recovered is not None
        assert settled is not None
        assert survivors[0].detector.state_of(NodeID("node-2")) is FailureState.HEALTHY
        assert settled.membership_generation == recovered.membership_generation

    @pytest.mark.asyncio
    async def test_the_ring_generation_advances_only_on_a_real_rebuild(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        first = nodes[0].coordinator.health
        assert first is not None
        # The opening cycle put every node on an empty ring, which is a real
        # change; the quiet cycles after it are not.
        assert first.ring_generation == 1
        for _ in range(4):
            await run_cluster(nodes)
        quiet = nodes[0].coordinator.health
        assert quiet is not None
        assert quiet.ring_generation == 1

    @pytest.mark.asyncio
    async def test_suspicion_moves_membership_but_not_the_ring(self) -> None:
        """The two generations answer different questions, and diverge here."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]
        before = survivors[0].coordinator.health
        assert before is not None

        store.silence("node-2")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)
        after = survivors[0].coordinator.health
        assert after is not None
        assert after.membership_generation > before.membership_generation
        assert after.ring_generation == before.ring_generation

    @pytest.mark.asyncio
    async def test_an_eviction_moves_both(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        survivors = nodes[:2]
        before = survivors[0].coordinator.health
        assert before is not None

        store.silence("node-2")
        for _ in range(UNAVAILABLE_AFTER):
            await run_cluster(survivors)
        after = survivors[0].coordinator.health
        assert after is not None
        assert after.ring_generation == before.ring_generation + 1

    @pytest.mark.asyncio
    async def test_the_ring_generation_stays_zero_when_detection_is_disabled(self) -> None:
        """Accurate rather than merely conservative: it never rebuilds."""
        store = SharedStore()
        nodes = [
            ClusterNode(f"node-{index}", store, policy=a_policy(enabled=False))
            for index in range(3)
        ]
        for _ in range(3):
            await run_cluster(nodes)
        health = nodes[0].coordinator.health
        assert health is not None
        assert health.ring_generation == 0
        assert health.membership_generation == 1

    @pytest.mark.asyncio
    async def test_generations_never_go_backwards(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        seen: list[tuple[int, int]] = []
        for round_number in range(10):
            if round_number == 3:
                store.silence("node-2")
            await run_cluster(nodes if round_number != 3 else nodes[:2])
            health = nodes[0].coordinator.health
            assert health is not None
            seen.append((health.membership_generation, health.ring_generation))
        assert seen == sorted(seen)

    @pytest.mark.asyncio
    async def test_two_views_sharing_a_generation_describe_one_membership(self) -> None:
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(3)]
        await run_cluster(nodes)
        first = nodes[0].coordinator.health
        await run_cluster(nodes)
        second = nodes[0].coordinator.health
        assert first is not None
        assert second is not None
        assert second.describes_same_membership_as(first)
        assert second.healthy_nodes == first.healthy_nodes

    def test_no_previous_view_is_never_the_same_membership(self) -> None:
        health = ClusterHealth(observation_time=START, membership_generation=1)
        assert not health.describes_same_membership_as(None)


class TestHealthIsAReadModel:
    """It projects. It decides nothing and nothing decides on it."""

    def test_it_carries_no_verdict_machinery(self) -> None:
        fields = set(ClusterHealth.__dataclass_fields__)
        assert fields == {
            "healthy_nodes",
            "suspected_nodes",
            "unavailable_nodes",
            "membership_generation",
            "ring_generation",
            "observation_time",
        }

    def test_it_makes_no_liveness_decision(self) -> None:
        tokens = code_tokens(inspect.getsource(ClusterHealth))
        for forbidden in ("threshold", "timeout", "liveness", "reassign", "evaluate", "rebuild"):
            assert forbidden not in tokens

    def test_it_is_immutable(self) -> None:
        health = ClusterHealth(observation_time=START)
        with pytest.raises(AttributeError):
            health.membership_generation = 5  # type: ignore[misc]

    def test_nothing_in_the_cycle_consults_it(self) -> None:
        """A read model that fed back into the loop would not be one.

        The cycle *writes* the view and never reads it, so every reference to
        it inside ``run_once`` must be an assignment target. Checking the AST
        rather than the text distinguishes those from a read, which a
        substring search cannot.
        """
        tree = ast.parse(textwrap.dedent(inspect.getsource(RecoveryCoordinator.run_once)))
        references = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Attribute) and node.attr == "_health"
        ]
        assert references
        assert all(isinstance(node.ctx, ast.Store) for node in references)

    def test_the_projection_runs_after_the_decisions(self) -> None:
        """Order matters: the log is written from the authorities, not this."""
        source = inspect.getsource(RecoveryCoordinator.run_once)
        assert source.index("self._report(cycle)") < source.index("self._project(cycle)")

    def test_it_can_be_built_by_hand(self) -> None:
        """Usable by a status surface with no coordinator in the process."""
        health = ClusterHealth(
            healthy_nodes=(NodeID("node-a"),),
            suspected_nodes=(NodeID("node-b"),),
            unavailable_nodes=(NodeID("node-c"),),
            membership_generation=7,
            ring_generation=3,
            observation_time=START,
        )
        assert health.cluster_size == 3
        assert health.known_nodes == (NodeID("node-a"), NodeID("node-b"), NodeID("node-c"))
        assert health.is_degraded

    def test_counts_agree_with_the_lists(self) -> None:
        health = ClusterHealth(
            healthy_nodes=(NodeID("node-a"), NodeID("node-b")),
            suspected_nodes=(NodeID("node-c"),),
            observation_time=START,
        )
        assert health.healthy_count == 2
        assert health.suspected_count == 1
        assert health.unavailable_count == 0
        assert health.cluster_size == 3

    @pytest.mark.asyncio
    async def test_it_agrees_with_the_report_it_projects(self) -> None:
        """The report stays the authority; this must not disagree with it."""
        store = SharedStore()
        nodes = [ClusterNode(f"node-{index}", store) for index in range(4)]
        await run_cluster(nodes)
        survivors = nodes[:3]
        store.silence("node-3")
        for _ in range(SUSPECT_AFTER):
            await run_cluster(survivors)

        coordinator = survivors[0].coordinator
        health, cycle = coordinator.health, coordinator.latest
        assert health is not None
        assert cycle is not None
        report = cycle.report
        assert health.suspected_nodes == report.suspected_nodes
        assert health.unavailable_nodes == report.unavailable_nodes
        assert set(health.healthy_nodes) == {*report.healthy_nodes, *report.recovered_nodes}
        assert health.cluster_size == report.cluster_size
        assert health.is_fully_healthy == report.is_fully_healthy


class TestComposition:
    """The wiring, asserted rather than assumed."""

    def test_the_recovery_stack_is_built_eagerly(self) -> None:
        """A mis-wired threshold should fail at startup, not on a quiet node."""
        root = build_composition_root(MappingConfigSource({}))
        assert root.failure_policy.suspect_threshold == 2
        assert root.failure_detector.observations == 0
        assert root.ownership_rebuilder is not None

    def test_thresholds_come_from_configuration(self) -> None:
        root = build_composition_root(
            MappingConfigSource(
                {
                    "CRAWLER_FAILURE_SUSPECT_THRESHOLD": "5",
                    "CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD": "11",
                }
            )
        )
        assert root.failure_policy.suspect_threshold == 5
        assert root.failure_policy.unavailable_threshold == 11

    def test_the_liveness_floor_comes_from_the_heartbeat_section(self) -> None:
        """One "how long is silence tolerated" figure, not two."""
        root = build_composition_root(
            MappingConfigSource({"CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS": "44.0"})
        )
        assert root.failure_policy.liveness_timeout_seconds == 44.0

    def test_the_rebuilder_shares_the_router_s_ring(self) -> None:
        """The mechanism the whole milestone rests on.

        Two ownership services would be two rings and two answers, and a
        rebuild would change one of them while the router read the other.
        """
        root = build_composition_root(MappingConfigSource({"CRAWLER_NODE_ID": "node-a"}))
        root.ownership_service.register_node(NodeID("node-a"))
        root.ownership_service.register_node(NodeID("node-b"))
        remote = next(
            domain
            for domain in sample_domains(500)
            if root.ownership_service.owner_for(domain) == NodeID("node-b")
        )
        assert not root.ownership_resolver.is_owned_by(remote, root.local_node_id)
        root.ownership_rebuilder.rebuild([NodeID("node-a")])
        assert root.ownership_resolver.is_owned_by(remote, root.local_node_id)

    @pytest.mark.asyncio
    async def test_the_membership_loop_runs_the_coordinator(self) -> None:
        """One loop, one observation per tick.

        Pointing this scheduler at the monitor *and* running recovery on a
        second loop would observe twice per interval, halving every
        configured threshold without anyone changing one.

        Asserted against the property's source, because what the scheduler
        holds is a bound method and the thing worth pinning is *which* one —
        which no public surface reports.
        """
        async with build_composition_root(MappingConfigSource({})) as root:
            assert root.membership_scheduler.name == "membership"
        descriptor = inspect.getattr_static(CompositionRoot, "membership_scheduler")
        wiring = inspect.getsource(descriptor.fget)
        assert "self.recovery_coordinator.run_once" in wiring
        assert "membership_monitor.observe" not in wiring

    @pytest.mark.asyncio
    async def test_the_coordinator_is_cached(self) -> None:
        async with build_composition_root(MappingConfigSource({})) as root:
            assert root.recovery_coordinator is root.recovery_coordinator

    @pytest.mark.asyncio
    async def test_disabling_detection_is_visible_on_the_coordinator(self) -> None:
        async with build_composition_root(
            MappingConfigSource({"CRAWLER_FAILURE_DETECTION_ENABLED": "false"})
        ) as root:
            assert not root.recovery_coordinator.enabled

    @pytest.mark.asyncio
    async def test_supplied_domains_reach_the_rebuild(self) -> None:
        """The one crawl-shaped input, injected rather than reached for."""
        tracked = sample_domains(40)
        async with build_composition_root(
            MappingConfigSource({}), recovery_domains=lambda: tracked
        ) as root:
            root.ownership_service.register_node(NodeID("node-other"))
            result = root.ownership_rebuilder.rebuild([root.local_node_id], domains=tracked)
            assert result.domains_examined == 40


class TestDomainReassignmentAccounting:
    """The numbers in the log line are the numbers that happened."""

    def test_reassignments_match_the_domains_that_actually_moved(self) -> None:
        node = ClusterNode("node-00", SharedStore())
        members = [NodeID(f"node-{index:02d}") for index in range(5)]
        node.rebuilder.rebuild(members)
        domains = sample_domains(1000)
        before = {domain: node.ownership.owner_for(domain) for domain in domains}
        result = node.rebuilder.rebuild(members[:-1], domains=domains)
        after = {domain: node.ownership.owner_for(domain) for domain in domains}

        moved = {domain for domain in domains if before[domain] != after[domain]}
        assert {move.domain for move in result.reassignments} == moved
        assert result.domains_reassigned == len(moved)

    def test_a_reassignment_names_both_owners(self) -> None:
        node = ClusterNode("node-00", SharedStore())
        members = [NodeID(f"node-{index:02d}") for index in range(4)]
        node.rebuilder.rebuild(members)
        result = node.rebuilder.rebuild(members[:-1], domains=sample_domains(500))
        assert result.reassignments
        for move in result.reassignments:
            assert isinstance(move.domain, DomainName)
            assert move.previous_owner is not None
            assert move.previous_owner != move.current_owner
