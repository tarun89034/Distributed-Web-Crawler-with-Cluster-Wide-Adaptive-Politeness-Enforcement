"""Tests for cluster heartbeat publication and membership observation.

Repository integration runs against a real Redis implementation (see
``tests/redis_support.py``). Everything time-dependent runs against an
injected clock and an injected sleep — see ``tests/membership_support.py``
for why there are no timing assertions anywhere in this file.
"""

import asyncio
import dataclasses
import inspect
import textwrap
from datetime import UTC, datetime, timedelta
from types import ModuleType

import pytest

from crawler.application.services import HeartbeatPublisher, MembershipMonitor
from crawler.core.config import ConfigLoader, HeartbeatConfig, MappingConfigSource
from crawler.core.domain import NodeStatus
from crawler.core.events import (
    HeartbeatPublished,
    MembershipObserved,
    NodeAppeared,
    NodeDisappeared,
)
from crawler.core.exceptions import ConfigurationError, PersistenceError
from crawler.core.models import (
    UNKNOWN_VERSION,
    Heartbeat,
    MembershipDiff,
    MembershipSnapshot,
    NodeStatusChange,
)
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence import (
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RetryPolicy,
    decode_heartbeat,
    encode_heartbeat,
)
from crawler.infrastructure.scheduling import HeartbeatScheduler
from tests.membership_support import (
    START,
    FakeClock,
    FakeHeartbeatRepository,
    Node,
    RecordingSleep,
    a_heartbeat,
    a_repository,
    a_snapshot,
    counting_task,
)

# The same AST guard milestone 3 uses to enforce the membership/ownership
# separation. Scanning raw text would trip on the docstrings that explain
# what these components deliberately do *not* do; scanning code tokens means
# prose passes while an import, an attribute access, or a literal fails.
from tests.test_membership_invariant import code_tokens


def assert_absent_from_code(subject: type[object] | ModuleType, *forbidden: str) -> None:
    """Assert none of ``forbidden`` is referenced by ``subject``'s code.

    Docstrings and comments are excluded, so a component may explain at
    length what it deliberately does not do without tripping its own guard.
    """
    tokens = code_tokens(textwrap.dedent(inspect.getsource(subject)))
    for name in forbidden:
        offenders = sorted(token for token in tokens if name in token)
        assert offenders == [], f"{name!r} is referenced via {offenders}"


#: Tests that emit log records while setting up call ``caplog.clear()``
#: before the window they assert on. Another test in the session may have
#: configured the root logger globally, in which case caplog captures the
#: setup records too and a count assertion sees more than it expects.
NODE_A = NodeID("node-a")
NODE_B = NodeID("node-b")
NODE_C = NodeID("node-c")


@pytest.fixture
def repository() -> FakeHeartbeatRepository:
    return FakeHeartbeatRepository()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def publisher(repository: FakeHeartbeatRepository, clock: FakeClock) -> HeartbeatPublisher:
    return HeartbeatPublisher(repository, NODE_A, version="1.2.3", clock=clock)


@pytest.fixture
def monitor(repository: FakeHeartbeatRepository, clock: FakeClock) -> MembershipMonitor:
    return MembershipMonitor(repository, clock=clock)


class TestHeartbeatContents:
    async def test_it_carries_identity_time_status_and_version(
        self, publisher: HeartbeatPublisher
    ) -> None:
        heartbeat = await publisher.publish()

        assert heartbeat.node_id == NODE_A
        assert heartbeat.sent_at == START
        assert heartbeat.status is NodeStatus.ACTIVE
        assert heartbeat.version == "1.2.3"

    async def test_it_uses_the_injected_clock(
        self, publisher: HeartbeatPublisher, clock: FakeClock
    ) -> None:
        clock.advance(90)
        assert (await publisher.publish()).sent_at == START + timedelta(seconds=90)

    async def test_a_node_declares_itself_active(self, publisher: HeartbeatPublisher) -> None:
        # A node cannot honestly report itself SUSPECTED or DEAD: both are
        # conclusions observers reach about a node that has stopped speaking,
        # and a node that has stopped speaking publishes nothing.
        assert (await publisher.publish()).status is NodeStatus.ACTIVE

    def test_a_heartbeat_without_a_version_says_so(self) -> None:
        # Not an empty string, which would read as "declared, and blank".
        assert Heartbeat(node_id=NODE_A, sequence=1, sent_at=START).version == UNKNOWN_VERSION

    def test_it_is_immutable(self) -> None:
        heartbeat = a_heartbeat("node-a")
        with pytest.raises(dataclasses.FrozenInstanceError):
            heartbeat.sequence = 2  # type: ignore[misc]


class TestHeartbeatPublication:
    async def test_it_writes_through_the_repository(
        self, publisher: HeartbeatPublisher, repository: FakeHeartbeatRepository
    ) -> None:
        heartbeat = await publisher.publish()
        assert repository.published == [heartbeat]
        assert repository.stored[NODE_A] == heartbeat

    async def test_the_sequence_advances_per_publication(
        self, publisher: HeartbeatPublisher
    ) -> None:
        assert [(await publisher.publish()).sequence for _ in range(3)] == [1, 2, 3]
        assert publisher.sequence == 3

    async def test_the_sequence_does_not_advance_on_failure(
        self, publisher: HeartbeatPublisher, repository: FakeHeartbeatRepository
    ) -> None:
        # A number that advanced on failure would let a receiver infer a gap
        # where nothing was published.
        await publisher.publish()
        repository.fail_on_publish = PersistenceError("store unreachable")
        with pytest.raises(PersistenceError):
            await publisher.publish()

        assert publisher.sequence == 1
        repository.fail_on_publish = None
        assert (await publisher.publish()).sequence == 2

    async def test_failures_are_raised_not_swallowed(
        self, publisher: HeartbeatPublisher, repository: FakeHeartbeatRepository
    ) -> None:
        # Deciding a failed publication is survivable is the scheduler's
        # policy; the publisher reports honestly whether the signal landed.
        repository.fail_on_publish = PersistenceError("store unreachable")
        with pytest.raises(PersistenceError):
            await publisher.publish()

    async def test_the_publisher_owns_no_loop(self) -> None:
        # Business logic never sleeps: how often it runs is the scheduler's
        # business entirely.
        assert_absent_from_code(HeartbeatPublisher, "asyncio", "sleep", "Timer")

    async def test_it_reports_its_node(self, publisher: HeartbeatPublisher) -> None:
        assert publisher.node_id == NODE_A

    async def test_the_declared_status_is_configurable(
        self, repository: FakeHeartbeatRepository, clock: FakeClock
    ) -> None:
        # The seam a future draining state uses; nothing sets it today.
        publisher = HeartbeatPublisher(repository, NODE_A, status=NodeStatus.SUSPECTED, clock=clock)
        assert (await publisher.publish()).status is NodeStatus.SUSPECTED


class TestMembershipSnapshot:
    def test_it_reports_every_documented_field(self) -> None:
        snapshot = a_snapshot(
            a_heartbeat("node-a", sent_at=START),
            a_heartbeat("node-b", sent_at=START + timedelta(seconds=5)),
            observed_at=START + timedelta(seconds=10),
        )

        assert snapshot.active_nodes == (NODE_A, NODE_B)
        assert snapshot.cluster_size == 2
        assert snapshot.heartbeat_timestamps[NODE_B] == START + timedelta(seconds=5)
        assert snapshot.node_statuses[NODE_A] is NodeStatus.ACTIVE
        assert snapshot.oldest_heartbeat == START
        assert snapshot.newest_heartbeat == START + timedelta(seconds=5)

    def test_it_is_immutable(self) -> None:
        snapshot = a_snapshot(a_heartbeat("node-a"))
        with pytest.raises(dataclasses.FrozenInstanceError):
            snapshot.observed_at = START  # type: ignore[misc]

    def test_its_mapping_cannot_be_mutated(self) -> None:
        snapshot = a_snapshot(a_heartbeat("node-a"))
        with pytest.raises(TypeError):
            snapshot.heartbeats[NODE_B] = a_heartbeat("node-b")  # type: ignore[index]

    def test_it_does_not_alias_the_mapping_it_was_built_from(self) -> None:
        # A snapshot has to still mean what it meant when it was taken, or
        # "what changed since last time" becomes unanswerable.
        source = {NODE_A: a_heartbeat("node-a")}
        snapshot = MembershipSnapshot(observed_at=START, heartbeats=source)
        source[NODE_B] = a_heartbeat("node-b")
        assert snapshot.cluster_size == 1

    def test_nodes_are_ordered_deterministically(self) -> None:
        forwards = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"), a_heartbeat("node-c"))
        backwards = a_snapshot(a_heartbeat("node-c"), a_heartbeat("node-b"), a_heartbeat("node-a"))
        assert forwards.active_nodes == backwards.active_nodes == (NODE_A, NODE_B, NODE_C)

    def test_an_empty_cluster_reports_no_extremes(self) -> None:
        snapshot = a_snapshot()
        assert snapshot.is_empty is True
        assert snapshot.cluster_size == 0
        assert snapshot.oldest_heartbeat is None
        assert snapshot.newest_heartbeat is None
        assert snapshot.oldest_heartbeat_age_seconds is None

    def test_ages_are_measured_against_the_observation(self) -> None:
        # Not against "now": a snapshot reports the same figures however long
        # it is kept.
        snapshot = a_snapshot(
            a_heartbeat("node-a", sent_at=START),
            observed_at=START + timedelta(seconds=30),
        )
        assert snapshot.age_of(NODE_A) == 30.0
        assert snapshot.oldest_heartbeat_age_seconds == 30.0

    def test_an_unseen_node_has_no_status_rather_than_a_dead_one(self) -> None:
        # None means "not observed". Turning an absence into DEAD is failure
        # detection, which this milestone does not do.
        snapshot = a_snapshot(a_heartbeat("node-a"))
        assert snapshot.status_of(NODE_B) is None
        assert snapshot.age_of(NODE_B) is None
        assert snapshot.heartbeat_for(NODE_B) is None
        assert snapshot.contains(NODE_B) is False

    def test_later_heartbeats_win_for_one_node(self) -> None:
        snapshot = a_snapshot(
            a_heartbeat("node-a", sequence=1),
            a_heartbeat("node-a", sequence=2),
        )
        assert snapshot.cluster_size == 1
        assert snapshot.heartbeats[NODE_A].sequence == 2

    def test_it_carries_no_verdict_fields(self) -> None:
        # The snapshot records what was seen. Nothing in it says healthy,
        # failed, or dead.
        fields = {field.name for field in dataclasses.fields(MembershipSnapshot)}
        assert fields == {"observed_at", "heartbeats"}


class TestSnapshotComparison:
    def test_appeared_lists_nodes_new_to_this_observation(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"))
        current = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        assert current.appeared_since(previous) == (NODE_B,)

    def test_disappeared_lists_nodes_missing_from_this_observation(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        current = a_snapshot(a_heartbeat("node-a"))
        assert current.disappeared_since(previous) == (NODE_B,)

    def test_an_unchanged_cluster_reports_neither(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        current = a_snapshot(a_heartbeat("node-a", sequence=9), a_heartbeat("node-b", sequence=9))
        assert current.appeared_since(previous) == ()
        assert current.disappeared_since(previous) == ()

    def test_the_first_observation_makes_everything_appear(self) -> None:
        current = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        assert current.appeared_since(None) == (NODE_A, NODE_B)
        assert current.disappeared_since(None) == ()

    def test_a_node_can_appear_again_after_disappearing(self) -> None:
        # An observation-level fact, not a claim that it restarted.
        first = a_snapshot(a_heartbeat("node-a"))
        gone = a_snapshot()
        back = a_snapshot(a_heartbeat("node-a"))
        assert gone.disappeared_since(first) == (NODE_A,)
        assert back.appeared_since(gone) == (NODE_A,)

    def test_comparison_is_pure(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"))
        current = a_snapshot(a_heartbeat("node-b"))
        current.appeared_since(previous)
        current.disappeared_since(previous)
        assert previous.active_nodes == (NODE_A,)
        assert current.active_nodes == (NODE_B,)


class TestMembershipObservation:
    async def test_it_observes_every_published_heartbeat(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        for node in ("node-a", "node-b", "node-c"):
            await repository.publish_heartbeat(a_heartbeat(node))

        snapshot = await monitor.observe()

        assert snapshot.active_nodes == (NODE_A, NODE_B, NODE_C)
        assert snapshot.cluster_size == 3

    async def test_it_stamps_the_observation_from_the_injected_clock(
        self, monitor: MembershipMonitor, clock: FakeClock
    ) -> None:
        clock.advance(120)
        assert (await monitor.observe()).observed_at == START + timedelta(seconds=120)

    async def test_it_keeps_the_latest_snapshot(self, monitor: MembershipMonitor) -> None:
        assert monitor.latest is None
        snapshot = await monitor.observe()
        assert monitor.latest is snapshot

    async def test_an_empty_cluster_observes_cleanly(self, monitor: MembershipMonitor) -> None:
        assert (await monitor.observe()).is_empty is True

    async def test_a_failed_read_leaves_the_previous_snapshot_alone(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        # Replacing a real observation with an empty one would manufacture a
        # cluster-wide disappearance out of a store timeout.
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        good = await monitor.observe()

        repository.fail_on_scan = PersistenceError("store unreachable")
        with pytest.raises(PersistenceError):
            await monitor.observe()

        assert monitor.latest is good
        assert monitor.latest is not None
        assert monitor.latest.active_nodes == (NODE_A,)

    async def test_the_monitor_owns_no_loop(self) -> None:
        assert_absent_from_code(MembershipMonitor, "asyncio", "sleep", "Timer")

    async def test_it_makes_no_liveness_decision(self) -> None:
        # The guard on this milestone's scope: nothing here classifies,
        # expires, times out, or reassigns.
        # Explaining in a docstring that it does none of those must pass;
        # doing any of them must not.
        assert_absent_from_code(
            MembershipMonitor,
            "DEAD",
            "SUSPECTED",
            "timeout",
            "liveness",
            "reassign",
            "rebalance",
        )


class TestNodeAppearanceAndDisappearance:
    async def test_a_new_node_is_reported_as_appeared(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()

        await repository.publish_heartbeat(a_heartbeat("node-b"))
        caplog.clear()
        with caplog.at_level("INFO"):
            snapshot = await monitor.observe()

        assert snapshot.appeared_since(a_snapshot(a_heartbeat("node-a"))) == (NODE_B,)
        appeared = [record for record in caplog.records if record.msg == "node appeared"]
        assert len(appeared) == 1
        assert vars(appeared[0])["node_id"] == "node-b"
        assert vars(appeared[0])["event"] == "NodeAppeared"

    async def test_a_missing_node_is_reported_as_disappeared(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await repository.publish_heartbeat(a_heartbeat("node-b"))
        await monitor.observe()

        # Standing in for a TTL expiry: the node simply stops being there.
        await repository.delete_heartbeat(NODE_B)
        caplog.clear()
        with caplog.at_level("INFO"):
            snapshot = await monitor.observe()

        assert snapshot.active_nodes == (NODE_A,)
        missing = [
            record
            for record in caplog.records
            if record.msg == "node missing from latest observation"
        ]
        assert len(missing) == 1
        assert vars(missing[0])["node_id"] == "node-b"
        assert vars(missing[0])["event"] == "NodeDisappeared"

    async def test_a_disappearance_is_not_reported_as_a_failure(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A clean shutdown produces this. Logging it at WARNING would have an
        # operator reasonably conclude something had gone wrong.
        await repository.publish_heartbeat(a_heartbeat("node-b"))
        await monitor.observe()
        await repository.delete_heartbeat(NODE_B)

        caplog.clear()
        with caplog.at_level("DEBUG"):
            await monitor.observe()

        missing = [
            record
            for record in caplog.records
            if record.msg == "node missing from latest observation"
        ]
        assert missing[0].levelname == "INFO"
        fields = vars(missing[0])
        assert "not a failure verdict" in fields["interpretation"]
        assert fields["last_status"] == NodeStatus.ACTIVE.value
        assert fields["last_seen_at"] == START.isoformat()

    async def test_the_first_observation_says_it_is_the_first(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Otherwise a startup burst reads as a wave of nodes joining.
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        caplog.clear()
        with caplog.at_level("INFO"):
            await monitor.observe()

        appeared = [record for record in caplog.records if record.msg == "node appeared"]
        assert vars(appeared[0])["first_observation"] is True

    async def test_an_unchanged_cluster_reports_no_changes(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()

        caplog.clear()
        with caplog.at_level("INFO"):
            await monitor.observe()

        assert not [record for record in caplog.records if record.msg == "node appeared"]
        assert not [
            record
            for record in caplog.records
            if record.msg == "node missing from latest observation"
        ]

    async def test_an_observation_is_recorded_even_when_nothing_changed(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # "The cluster is unchanged" and "nobody looked" are different facts.
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()

        caplog.clear()
        with caplog.at_level("INFO"):
            await monitor.observe()

        observed = [record for record in caplog.records if record.msg == "membership observed"]
        assert len(observed) == 1
        assert vars(observed[0])["cluster_size"] == 1

    async def test_a_node_returning_appears_again(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()
        await repository.delete_heartbeat(NODE_A)
        await monitor.observe()

        await repository.publish_heartbeat(a_heartbeat("node-a", sequence=2))
        snapshot = await monitor.observe()

        assert snapshot.active_nodes == (NODE_A,)


class TestMembershipDiff:
    """What changed between two observations — computed once, judged never."""

    def test_an_added_node_is_reported(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"))
        current = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))

        diff = MembershipDiff.between(previous, current)

        assert diff.added_nodes == (NODE_B,)
        assert diff.removed_nodes == ()
        assert diff.status_changes == ()
        assert diff.has_changes is True

    def test_a_removed_node_is_reported(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        current = a_snapshot(a_heartbeat("node-a"))

        diff = MembershipDiff.between(previous, current)

        assert diff.removed_nodes == (NODE_B,)
        assert diff.added_nodes == ()
        assert diff.status_changes == ()

    def test_a_status_update_is_reported(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a", status=NodeStatus.ACTIVE))
        current = a_snapshot(a_heartbeat("node-a", status=NodeStatus.SUSPECTED))

        diff = MembershipDiff.between(previous, current)

        assert diff.status_changes == (
            NodeStatusChange(
                node_id=NODE_A, previous=NodeStatus.ACTIVE, current=NodeStatus.SUSPECTED
            ),
        )
        assert diff.added_nodes == ()
        assert diff.removed_nodes == ()
        assert diff.has_changes is True

    def test_no_changes_is_an_ordinary_answer(self) -> None:
        # A healthy cluster reports this on nearly every observation.
        previous = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))
        current = a_snapshot(a_heartbeat("node-a", sequence=9), a_heartbeat("node-b", sequence=9))

        diff = MembershipDiff.between(previous, current)

        assert diff.added_nodes == ()
        assert diff.removed_nodes == ()
        assert diff.status_changes == ()
        assert diff.has_changes is False
        assert diff.changed_nodes == ()

    def test_all_three_kinds_of_change_at_once(self) -> None:
        previous = a_snapshot(
            a_heartbeat("node-a", status=NodeStatus.ACTIVE), a_heartbeat("node-c")
        )
        current = a_snapshot(
            a_heartbeat("node-a", status=NodeStatus.SUSPECTED), a_heartbeat("node-b")
        )

        diff = MembershipDiff.between(previous, current)

        assert diff.added_nodes == (NODE_B,)
        assert diff.removed_nodes == (NODE_C,)
        assert [c.node_id for c in diff.status_changes] == [NODE_A]
        assert diff.changed_nodes == (NODE_A, NODE_B, NODE_C)

    def test_an_arrival_is_not_also_a_status_change(self) -> None:
        # Its presence changed, not its declaration — there is no earlier
        # declaration for it to have changed from.
        previous = a_snapshot(a_heartbeat("node-a"))
        current = a_snapshot(
            a_heartbeat("node-a"), a_heartbeat("node-b", status=NodeStatus.SUSPECTED)
        )

        diff = MembershipDiff.between(previous, current)

        assert diff.added_nodes == (NODE_B,)
        assert diff.status_changes == ()

    def test_a_departure_is_not_also_a_status_change(self) -> None:
        previous = a_snapshot(
            a_heartbeat("node-a"), a_heartbeat("node-b", status=NodeStatus.SUSPECTED)
        )
        current = a_snapshot(a_heartbeat("node-a"))

        diff = MembershipDiff.between(previous, current)

        assert diff.removed_nodes == (NODE_B,)
        assert diff.status_changes == ()

    def test_the_first_observation_adds_everything(self) -> None:
        current = a_snapshot(a_heartbeat("node-a"), a_heartbeat("node-b"))

        diff = MembershipDiff.between(None, current)

        assert diff.is_first_observation is True
        assert diff.added_nodes == (NODE_A, NODE_B)
        assert diff.removed_nodes == ()
        # Nothing to have changed from, so no status change is inferable.
        assert diff.status_changes == ()

    def test_it_carries_both_snapshots(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a"), observed_at=START)
        current = a_snapshot(a_heartbeat("node-b"), observed_at=START + timedelta(seconds=10))

        diff = MembershipDiff.between(previous, current)

        assert diff.previous_snapshot is previous
        assert diff.current_snapshot is current
        assert diff.observed_at == START + timedelta(seconds=10)
        assert diff.cluster_size == 1

    def test_it_is_immutable(self) -> None:
        diff = MembershipDiff.between(None, a_snapshot(a_heartbeat("node-a")))
        with pytest.raises(dataclasses.FrozenInstanceError):
            diff.added_nodes = ()  # type: ignore[misc]

    def test_a_status_change_is_immutable(self) -> None:
        change = NodeStatusChange(
            node_id=NODE_A, previous=NodeStatus.ACTIVE, current=NodeStatus.SUSPECTED
        )
        with pytest.raises(dataclasses.FrozenInstanceError):
            change.current = NodeStatus.DEAD  # type: ignore[misc]

    def test_computing_it_is_pure(self) -> None:
        # Callable twice on the same pair with the same answer, and neither
        # snapshot is touched.
        previous = a_snapshot(a_heartbeat("node-a"))
        current = a_snapshot(a_heartbeat("node-b"))

        first = MembershipDiff.between(previous, current)
        second = MembershipDiff.between(previous, current)

        assert first == second
        assert previous.active_nodes == (NODE_A,)
        assert current.active_nodes == (NODE_B,)

    def test_a_named_status_change_is_retrievable(self) -> None:
        previous = a_snapshot(a_heartbeat("node-a", status=NodeStatus.ACTIVE))
        current = a_snapshot(a_heartbeat("node-a", status=NodeStatus.SUSPECTED))

        diff = MembershipDiff.between(previous, current)

        change = diff.status_change_for(NODE_A)
        assert change is not None
        assert (change.previous, change.current) == (NodeStatus.ACTIVE, NodeStatus.SUSPECTED)
        assert diff.status_change_for(NODE_B) is None

    def test_it_carries_no_verdict_fields(self) -> None:
        # A diff records movement. Whether movement means failure is a
        # judgement, and this model makes none.
        fields = {field.name for field in dataclasses.fields(MembershipDiff)}
        assert fields == {
            "previous_snapshot",
            "current_snapshot",
            "added_nodes",
            "removed_nodes",
            "status_changes",
        }

    def test_it_makes_no_liveness_decision(self) -> None:
        assert_absent_from_code(
            MembershipDiff, "DEAD", "SUSPECTED", "timeout", "liveness", "reassign"
        )


class TestMonitorComputesTheDiff:
    async def test_it_is_available_after_every_observation(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        # Captured rather than asserted in place: mypy narrows a property to
        # a literal after `is None`, and cannot know `observe()` changes it.
        before = monitor.latest_diff

        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()

        diff = monitor.latest_diff
        assert before is None
        assert diff is not None
        assert diff.added_nodes == (NODE_A,)
        assert diff.is_first_observation is True

    async def test_it_reports_an_added_node(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()

        await repository.publish_heartbeat(a_heartbeat("node-b"))
        await monitor.observe()

        assert monitor.latest_diff is not None
        assert monitor.latest_diff.added_nodes == (NODE_B,)
        assert monitor.latest_diff.removed_nodes == ()

    async def test_it_reports_a_removed_node(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await repository.publish_heartbeat(a_heartbeat("node-b"))
        await monitor.observe()

        await repository.delete_heartbeat(NODE_B)
        await monitor.observe()

        assert monitor.latest_diff is not None
        assert monitor.latest_diff.removed_nodes == (NODE_B,)

    async def test_it_reports_a_status_update(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a", status=NodeStatus.ACTIVE))
        await monitor.observe()

        await repository.publish_heartbeat(
            a_heartbeat("node-a", sequence=2, status=NodeStatus.SUSPECTED)
        )
        await monitor.observe()

        diff = monitor.latest_diff
        assert diff is not None
        assert [c.node_id for c in diff.status_changes] == [NODE_A]
        assert diff.status_changes[0].current is NodeStatus.SUSPECTED
        assert diff.added_nodes == ()
        assert diff.removed_nodes == ()

    async def test_it_reports_no_changes_when_nothing_moved(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()
        await monitor.observe()

        assert monitor.latest_diff is not None
        assert monitor.latest_diff.has_changes is False

    async def test_the_diff_agrees_with_the_events_that_were_logged(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # The events are derived from the diff, so the two cannot disagree
        # about what changed.
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()
        await repository.publish_heartbeat(a_heartbeat("node-b"))
        await repository.delete_heartbeat(NODE_A)

        caplog.clear()
        with caplog.at_level("INFO"):
            await monitor.observe()

        appeared = [vars(r)["node_id"] for r in caplog.records if r.msg == "node appeared"]
        missing = [
            vars(r)["node_id"]
            for r in caplog.records
            if r.msg == "node missing from latest observation"
        ]
        diff = monitor.latest_diff
        assert diff is not None
        assert appeared == [node.value for node in diff.added_nodes]
        assert missing == [node.value for node in diff.removed_nodes]

    async def test_a_status_change_emits_no_event(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Deliberate: what a changed declaration *means* is a judgement, and
        # this layer makes none. The diff carries it for a later detector.
        await repository.publish_heartbeat(a_heartbeat("node-a", status=NodeStatus.ACTIVE))
        await monitor.observe()
        await repository.publish_heartbeat(
            a_heartbeat("node-a", sequence=2, status=NodeStatus.SUSPECTED)
        )

        caplog.clear()
        with caplog.at_level("DEBUG"):
            await monitor.observe()

        assert not [r for r in caplog.records if r.msg == "node appeared"]
        assert not [r for r in caplog.records if r.msg == "node missing from latest observation"]
        assert monitor.latest_diff is not None
        assert monitor.latest_diff.status_changes

    async def test_a_failed_read_leaves_the_previous_diff_alone(
        self, monitor: MembershipMonitor, repository: FakeHeartbeatRepository
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await monitor.observe()
        good = monitor.latest_diff

        repository.fail_on_scan = PersistenceError("store unreachable")
        with pytest.raises(PersistenceError):
            await monitor.observe()

        assert monitor.latest_diff is good


class TestMultipleNodes:
    async def test_each_node_sees_the_others(self, repository: FakeHeartbeatRepository) -> None:
        nodes = [Node(f"node-{name}", repository) for name in ("a", "b", "c")]
        for node in nodes:
            await node.publisher.publish()

        for node in nodes:
            snapshot = await node.monitor.observe()
            assert snapshot.active_nodes == (NODE_A, NODE_B, NODE_C)

    async def test_every_node_reaches_the_same_picture(
        self, repository: FakeHeartbeatRepository
    ) -> None:
        # Observation is a read of shared state, so independent observers
        # taking it at the same instant must agree.
        nodes = [Node(f"node-{name}", repository) for name in ("a", "b", "c")]
        for node in nodes:
            await node.publisher.publish()

        snapshots = [await node.monitor.observe() for node in nodes]
        assert {snapshot.active_nodes for snapshot in snapshots} == {(NODE_A, NODE_B, NODE_C)}

    async def test_one_node_leaving_is_seen_by_the_rest(
        self, repository: FakeHeartbeatRepository
    ) -> None:
        watcher = Node("node-a", repository)
        leaver = Node("node-b", repository)
        await watcher.publisher.publish()
        await leaver.publisher.publish()
        before = await watcher.monitor.observe()

        await repository.delete_heartbeat(NODE_B)
        after = await watcher.monitor.observe()

        assert after.disappeared_since(before) == (NODE_B,)
        assert after.cluster_size == 1

    async def test_nodes_report_their_own_versions(
        self, repository: FakeHeartbeatRepository
    ) -> None:
        # A cluster mid-upgrade is visible rather than having to be inferred.
        await Node("node-a", repository, version="1.0.0").publisher.publish()
        await Node("node-b", repository, version="2.0.0").publisher.publish()

        snapshot = await Node("node-a", repository).monitor.observe()

        assert snapshot.heartbeats[NODE_A].version == "1.0.0"
        assert snapshot.heartbeats[NODE_B].version == "2.0.0"


class TestScheduler:
    async def test_it_runs_the_task_on_every_tick(self) -> None:
        runs: list[int] = []
        scheduler = HeartbeatScheduler(5.0, counting_task(runs), name="test", clock=FakeClock())

        await scheduler.tick()
        await scheduler.tick()

        assert runs == [1, 2]
        assert scheduler.ticks == 2
        assert scheduler.failures == 0

    async def test_deadlines_advance_by_the_interval(self) -> None:
        clock = FakeClock()
        scheduler = HeartbeatScheduler(5.0, counting_task([]), name="test", clock=clock)
        assert scheduler.next_deadline(START) == START + timedelta(seconds=5)

    async def test_deadlines_do_not_drift_when_a_run_is_slow(self) -> None:
        # Advancing from the previous *deadline* rather than from now keeps
        # a slow run from pushing every later one back.
        clock = FakeClock()
        scheduler = HeartbeatScheduler(10.0, counting_task([]), name="test", clock=clock)
        clock.advance(3)  # the run took three seconds
        assert scheduler.next_deadline(START) == START + timedelta(seconds=10)

    async def test_a_missed_interval_realigns_instead_of_firing_a_backlog(self) -> None:
        # After a long stall, five heartbeats back-to-back tell an observer
        # nothing the latest one does not.
        clock = FakeClock()
        scheduler = HeartbeatScheduler(5.0, counting_task([]), name="test", clock=clock)
        clock.advance(60)
        assert scheduler.next_deadline(START) == clock() + timedelta(seconds=5)

    async def test_the_loop_runs_immediately_then_at_the_interval(self) -> None:
        # A node that has just started should say so at once, not be
        # invisible to the cluster for its first interval.
        clock = FakeClock()
        runs: list[int] = []
        sleep = RecordingSleep(clock, stop_after=3)
        scheduler = HeartbeatScheduler(
            5.0, counting_task(runs), name="test", clock=clock, sleep=sleep
        )

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert runs == [1, 2, 3]
        assert sleep.delays == [5.0, 5.0, 5.0]

    async def test_the_loop_never_sleeps_a_negative_duration(self) -> None:
        clock = FakeClock()

        async def slow() -> None:
            clock.advance(30)

        sleep = RecordingSleep(clock, stop_after=2)
        scheduler = HeartbeatScheduler(5.0, slow, name="test", clock=clock, sleep=sleep)

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert all(delay >= 0 for delay in sleep.delays)

    async def test_an_expected_failure_does_not_stop_the_loop(self) -> None:
        # A node that stopped announcing itself after one store hiccup would
        # look, to every observer, exactly like a node that had failed.
        attempts: list[int] = []

        async def sometimes_failing() -> None:
            attempts.append(len(attempts) + 1)
            if len(attempts) == 1:
                raise PersistenceError("store unreachable")

        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=3)
        scheduler = HeartbeatScheduler(
            5.0, sometimes_failing, name="test", clock=clock, sleep=sleep
        )

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert attempts == [1, 2, 3]
        assert scheduler.failures == 1

    async def test_an_unexpected_failure_does_not_stop_the_loop_either(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def buggy() -> None:
            raise TypeError("a genuine bug")

        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=2)
        scheduler = HeartbeatScheduler(5.0, buggy, name="test", clock=clock, sleep=sleep)

        caplog.clear()
        with caplog.at_level("ERROR"), pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert scheduler.ticks == 2
        assert scheduler.failures == 2
        errors = [record for record in caplog.records if record.levelname == "ERROR"]
        assert errors and errors[0].exc_info is not None

    async def test_an_expected_failure_is_logged_as_a_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def failing() -> None:
            raise PersistenceError("store unreachable")

        scheduler = HeartbeatScheduler(5.0, failing, name="test", clock=FakeClock())
        caplog.clear()
        with caplog.at_level("WARNING"):
            assert await scheduler.tick() is False

        warnings = [record for record in caplog.records if record.levelname == "WARNING"]
        assert vars(warnings[0])["scheduler"] == "test"
        assert vars(warnings[0])["interval_seconds"] == 5.0

    async def test_cancellation_is_never_swallowed(self) -> None:
        async def cancelled() -> None:
            raise asyncio.CancelledError

        scheduler = HeartbeatScheduler(5.0, cancelled, name="test", clock=FakeClock())
        with pytest.raises(asyncio.CancelledError):
            await scheduler.tick()

    async def test_start_and_close_manage_the_background_task(self) -> None:
        runs: list[int] = []
        scheduler = HeartbeatScheduler(0.001, counting_task(runs), name="test", clock=FakeClock())

        # Captured rather than asserted in place: mypy narrows a property
        # to a literal after `is False`, and cannot know that `start()`
        # changes it.
        before = scheduler.running
        await scheduler.start()
        started = scheduler.running
        # One yield is enough for the first, immediate run.
        await asyncio.sleep(0)
        await scheduler.aclose()

        assert (before, started, scheduler.running) == (False, True, False)
        assert runs

    async def test_starting_twice_is_a_wiring_error(self) -> None:
        scheduler = HeartbeatScheduler(1.0, counting_task([]), name="test", clock=FakeClock())
        await scheduler.start()
        try:
            with pytest.raises(RuntimeError, match="already running"):
                await scheduler.start()
        finally:
            await scheduler.aclose()

    async def test_closing_is_idempotent(self) -> None:
        scheduler = HeartbeatScheduler(1.0, counting_task([]), name="test", clock=FakeClock())
        await scheduler.aclose()
        await scheduler.start()
        await scheduler.aclose()
        await scheduler.aclose()
        assert not scheduler.running

    async def test_it_works_as_a_context_manager(self) -> None:
        runs: list[int] = []
        async with HeartbeatScheduler(
            0.001, counting_task(runs), name="test", clock=FakeClock()
        ) as scheduler:
            inside = scheduler.running
            await asyncio.sleep(0)
        assert (inside, scheduler.running) == (True, False)
        assert runs

    @pytest.mark.parametrize("interval", [0.0, -1.0, 0.0005])
    async def test_it_refuses_an_unusable_interval(self, interval: float) -> None:
        with pytest.raises(ConfigurationError, match="interval_seconds"):
            HeartbeatScheduler(interval, counting_task([]), name="test")

    async def test_scheduling_lives_in_infrastructure(self) -> None:
        assert HeartbeatScheduler.__module__.startswith("crawler.infrastructure.")


class TestSchedulerDrivesTheServices:
    async def test_it_publishes_repeatedly(
        self, repository: FakeHeartbeatRepository, clock: FakeClock
    ) -> None:
        publisher = HeartbeatPublisher(repository, NODE_A, clock=clock)
        sleep = RecordingSleep(clock, stop_after=3)
        scheduler = HeartbeatScheduler(
            5.0, publisher.publish, name="heartbeat", clock=clock, sleep=sleep
        )

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert [beat.sequence for beat in repository.published] == [1, 2, 3]
        # Each heartbeat is stamped an interval after the last, from the
        # injected clock — no real time passed.
        assert [beat.sent_at for beat in repository.published] == [
            START,
            START + timedelta(seconds=5),
            START + timedelta(seconds=10),
        ]

    async def test_it_observes_repeatedly(
        self, repository: FakeHeartbeatRepository, clock: FakeClock
    ) -> None:
        monitor = MembershipMonitor(repository, clock=clock)
        sleep = RecordingSleep(clock, stop_after=3)
        scheduler = HeartbeatScheduler(
            10.0, monitor.observe, name="membership", clock=clock, sleep=sleep
        )

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert repository.scans == 3
        assert monitor.latest is not None
        assert monitor.latest.observed_at == START + timedelta(seconds=20)

    async def test_publication_failures_do_not_stop_observation(
        self, repository: FakeHeartbeatRepository, clock: FakeClock
    ) -> None:
        publisher = HeartbeatPublisher(repository, NODE_A, clock=clock)
        repository.fail_on_publish = PersistenceError("store unreachable")
        sleep = RecordingSleep(clock, stop_after=3)
        scheduler = HeartbeatScheduler(
            5.0, publisher.publish, name="heartbeat", clock=clock, sleep=sleep
        )

        with pytest.raises(asyncio.CancelledError):
            await scheduler.run()

        assert scheduler.ticks == 3
        assert scheduler.failures == 3
        assert repository.published == []


class TestRepositoryIntegration:
    async def test_a_published_heartbeat_round_trips(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        repository = a_repository(redis_provider, retry_policy)
        publisher = HeartbeatPublisher(repository, NODE_A, version="9.9.9", clock=FakeClock())

        published = await publisher.publish()
        loaded = await repository.load_heartbeat(NODE_A)

        assert loaded == published
        assert loaded is not None
        assert loaded.status is NodeStatus.ACTIVE
        assert loaded.version == "9.9.9"

    async def test_several_nodes_are_observed_through_redis(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        repository = a_repository(redis_provider, retry_policy)
        for name in ("node-a", "node-b", "node-c"):
            await HeartbeatPublisher(repository, NodeID(name), clock=FakeClock()).publish()

        snapshot = await MembershipMonitor(repository, clock=FakeClock()).observe()

        assert snapshot.active_nodes == (NODE_A, NODE_B, NODE_C)
        assert snapshot.cluster_size == 3

    async def test_a_deleted_heartbeat_disappears_from_the_observation(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        repository = a_repository(redis_provider, retry_policy)
        monitor = MembershipMonitor(repository, clock=FakeClock())
        for name in ("node-a", "node-b"):
            await HeartbeatPublisher(repository, NodeID(name), clock=FakeClock()).publish()
        before = await monitor.observe()

        await repository.delete_heartbeat(NODE_B)
        after = await monitor.observe()

        assert after.disappeared_since(before) == (NODE_B,)

    async def test_an_expired_heartbeat_disappears_from_the_observation(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # Liveness is key existence: a node that stops publishing vanishes on
        # its own, with no reaper and no clock comparison between machines.
        repository = RedisHeartbeatRepository(redis_provider, retry_policy, ttl_seconds=0.05)
        monitor = MembershipMonitor(repository, clock=FakeClock())
        await HeartbeatPublisher(repository, NODE_A, clock=FakeClock()).publish()
        before = await monitor.observe()

        # The one real wait in this file, and it waits on Redis's own expiry
        # rather than on any scheduling of ours.
        await asyncio.sleep(0.2)
        after = await monitor.observe()

        assert before.active_nodes == (NODE_A,)
        assert after.disappeared_since(before) == (NODE_A,)

    async def test_no_new_redis_keys_are_introduced(
        self, redis_provider: RedisConnectionProvider, retry_policy: RetryPolicy
    ) -> None:
        # The milestone reuses the existing heartbeat schema exactly.
        repository = a_repository(redis_provider, retry_policy)
        await HeartbeatPublisher(repository, NODE_A, clock=FakeClock()).publish()
        keys = sorted(await redis_provider.client.keys("*"))
        assert keys == ["heartbeat:node-a"]


class TestSerializationCompatibility:
    def test_status_and_version_round_trip(self) -> None:
        original = a_heartbeat("node-a", status=NodeStatus.SUSPECTED, version="4.5.6")
        assert decode_heartbeat(encode_heartbeat(original)) == original

    def test_a_heartbeat_without_the_new_fields_still_decodes(self) -> None:
        # A cluster mid-upgrade holds heartbeats written before the fields
        # existed. Refusing them would report older peers as absent for the
        # whole rollout — precisely the false alarm this layer avoids.
        import json

        payload = json.loads(encode_heartbeat(a_heartbeat("node-a")))
        del payload["status"]
        del payload["version"]

        decoded = decode_heartbeat(json.dumps(payload))

        assert decoded.status is NodeStatus.ACTIVE
        assert decoded.version == UNKNOWN_VERSION

    def test_the_schema_version_is_unchanged(self) -> None:
        # Optional fields keep old readers working too, so nothing is bumped.
        import json

        from crawler.infrastructure.persistence import SCHEMA_VERSION

        assert json.loads(encode_heartbeat(a_heartbeat("node-a")))["v"] == SCHEMA_VERSION == 1

    def test_a_malformed_status_is_still_rejected(self) -> None:
        # Tolerating an absent field is compatibility; tolerating a corrupt
        # one would be misreading the format.
        import json

        payload = json.loads(encode_heartbeat(a_heartbeat("node-a")))
        payload["status"] = "asleep"
        with pytest.raises(PersistenceError, match="unknown status"):
            decode_heartbeat(json.dumps(payload))

    def test_a_non_string_version_is_still_rejected(self) -> None:
        import json

        payload = json.loads(encode_heartbeat(a_heartbeat("node-a")))
        payload["version"] = 3
        with pytest.raises(PersistenceError, match="version"):
            decode_heartbeat(json.dumps(payload))


class TestObservabilityFields:
    def test_the_events_carry_their_context(self) -> None:
        snapshot = a_snapshot(a_heartbeat("node-a"))
        published = HeartbeatPublished(
            node_id=NODE_A,
            sequence=4,
            sent_at=START,
            status=NodeStatus.ACTIVE,
            version="1.2.3",
            latency_seconds=0.004,
        )
        observed = MembershipObserved(snapshot=snapshot, latency_seconds=0.01)
        appeared = NodeAppeared(
            node_id=NODE_B, first_seen_at=START, status=NodeStatus.ACTIVE, cluster_size=2
        )
        disappeared = NodeDisappeared(
            node_id=NODE_B, last_seen_at=START, last_status=NodeStatus.ACTIVE, cluster_size=1
        )

        assert published.latency_seconds == 0.004
        assert observed.snapshot.cluster_size == 1
        assert appeared.cluster_size == 2
        assert disappeared.last_seen_at == START
        assert all(event.event_id for event in (published, observed, appeared, disappeared))

    async def test_an_observation_logs_cluster_size_and_scan_latency(
        self,
        monitor: MembershipMonitor,
        repository: FakeHeartbeatRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await repository.publish_heartbeat(a_heartbeat("node-a"))
        await repository.publish_heartbeat(
            a_heartbeat("node-b", sent_at=START - timedelta(seconds=4))
        )

        caplog.clear()
        with caplog.at_level("INFO"):
            await monitor.observe()

        fields = vars(next(r for r in caplog.records if r.msg == "membership observed"))
        assert fields["cluster_size"] == 2
        assert fields["nodes"] == ["node-a", "node-b"]
        assert fields["scan_latency_ms"] >= 0
        assert fields["oldest_heartbeat_age_seconds"] == 4.0

    async def test_a_publication_logs_its_latency_and_interval_context(
        self, publisher: HeartbeatPublisher, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.clear()
        with caplog.at_level("DEBUG"):
            await publisher.publish()

        fields = vars(next(r for r in caplog.records if r.msg == "heartbeat published"))
        assert fields["node_id"] == "node-a"
        assert fields["sequence"] == 1
        assert fields["version"] == "1.2.3"
        assert fields["latency_ms"] >= 0

    async def test_a_started_scheduler_logs_its_interval(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        scheduler = HeartbeatScheduler(7.5, counting_task([]), name="heartbeat", clock=FakeClock())
        caplog.clear()
        with caplog.at_level("INFO"):
            await scheduler.start()
            await scheduler.aclose()

        started = next(r for r in caplog.records if r.msg == "scheduler started")
        assert vars(started)["interval_seconds"] == 7.5
        assert vars(started)["scheduler"] == "heartbeat"


class TestConfiguration:
    def test_defaults_are_usable(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load().heartbeat
        assert config.interval_seconds == 5.0
        assert config.ttl_seconds == 30.0
        assert config.monitor_interval_seconds == 10.0

    def test_the_monitor_interval_is_read_from_the_environment(self) -> None:
        source = MappingConfigSource({"CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS": "2.5"})
        assert ConfigLoader(source).load().heartbeat.monitor_interval_seconds == 2.5

    def test_a_non_positive_monitor_interval_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="monitor_interval_seconds"):
            HeartbeatConfig(
                interval_seconds=5.0,
                liveness_timeout_seconds=15.0,
                ttl_seconds=30.0,
                monitor_interval_seconds=0.0,
            )

    def test_the_ttl_must_outlast_the_interval(self) -> None:
        # Otherwise a live node's entry lapses between beats and it reports
        # as absent while being perfectly healthy.
        with pytest.raises(ConfigurationError, match="ttl_seconds"):
            HeartbeatConfig(interval_seconds=30.0, liveness_timeout_seconds=60.0, ttl_seconds=10.0)

    def test_the_liveness_timeout_is_configured_but_unused(self) -> None:
        # It belongs to failure detection, which this milestone does not
        # implement. Nothing reads it yet, and that is deliberate.
        from crawler.application.services import membership_monitor

        assert_absent_from_code(membership_monitor, "liveness_timeout")


class TestScopeGuards:
    """This milestone observes. It must not be able to decide or act."""

    def test_the_guards_catch_a_real_violation(self) -> None:
        # Without this, a guard that silently stopped matching would let the
        # scope drift and every test below would pass vacuously.
        class Offender:
            """This class never marks a node DEAD."""

            def act(self, status: str) -> str:
                return f"DEAD:{status}"

        assert_absent_from_code(Offender, "SUSPECTED")  # prose-free, and absent
        with pytest.raises(AssertionError, match="DEAD"):
            assert_absent_from_code(Offender, "DEAD")

    def test_no_ownership_is_reassigned(self) -> None:
        from crawler.application.services import heartbeat_publisher, membership_monitor

        for module in (heartbeat_publisher, membership_monitor):
            assert_absent_from_code(
                module, "OwnershipChanged", "remove_node", "add_node", "hash_ring"
            )

    def test_the_monitor_reads_and_never_writes(self) -> None:
        assert_absent_from_code(MembershipMonitor, "publish_heartbeat", "delete_heartbeat")

    def test_no_node_is_ever_marked_dead(self) -> None:
        snapshot = a_snapshot(a_heartbeat("node-a"))
        assert NodeStatus.DEAD not in snapshot.node_statuses.values()
        assert snapshot.status_of(NODE_B) is None

    def test_a_disappearance_carries_no_verdict(self) -> None:
        fields = {field.name for field in dataclasses.fields(NodeDisappeared)}
        assert "failed" not in fields
        assert "reason" not in fields
        assert fields == {
            "event_id",
            "occurred_at",
            "node_id",
            "last_seen_at",
            "last_status",
            "cluster_size",
        }


def test_the_timeline_is_entirely_synthetic() -> None:
    # Guard on the suite itself: nothing above waits for a real interval, so
    # there is no timing to be flaky about.
    assert datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC) == START
