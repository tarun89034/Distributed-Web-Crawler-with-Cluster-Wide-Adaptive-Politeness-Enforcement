"""Helpers for the cluster observation tests.

Every clock and every sleep here is injected. Nothing in this milestone
waits for real time to pass: a scheduler is driven by a fake sleep that
advances a fake clock, so a test asserts an exact sequence of deadlines
rather than hoping a real interval elapsed before the assertion ran. That is
what keeps timing tests from being flaky — there is no timing.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.application.services import HeartbeatPublisher, MembershipMonitor
from crawler.core.domain import NodeStatus
from crawler.core.models import Heartbeat, MembershipSnapshot
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence import RedisConnectionProvider, RedisHeartbeatRepository
from crawler.infrastructure.persistence.retry import RetryPolicy

#: Fixed origin for every test timeline.
START: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """A clock a test moves by hand.

    Time only ever advances because a test says so, which is what makes an
    assertion about an interval exact instead of approximate.
    """

    __slots__ = ("_now",)

    def __init__(self, start: datetime = START) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> datetime:
        """Move time forward and return the new instant."""
        self._now += timedelta(seconds=seconds)
        return self._now

    def set(self, moment: datetime) -> None:
        """Move time to ``moment``."""
        self._now = moment


class RecordingSleep:
    """A sleep that advances a clock instead of waiting, then stops the loop.

    Records every requested delay, so a test can assert the exact schedule a
    scheduler asked for. After ``stop_after`` calls it raises
    :class:`asyncio.CancelledError`, which is precisely how a real shutdown
    ends the loop — so the loop is exercised through its real exit path
    rather than a test-only one.
    """

    __slots__ = ("_clock", "_stop_after", "delays")

    def __init__(self, clock: FakeClock, *, stop_after: int) -> None:
        self._clock = clock
        self._stop_after = stop_after
        self.delays: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)
        self._clock.advance(seconds)
        if len(self.delays) >= self._stop_after:
            raise asyncio.CancelledError
        # Yield so the loop behaves like one with a real suspension point.
        await asyncio.sleep(0)


def a_heartbeat(
    node: str,
    *,
    sequence: int = 1,
    sent_at: datetime = START,
    status: NodeStatus = NodeStatus.ACTIVE,
    version: str = "1.2.3",
) -> Heartbeat:
    """Return a heartbeat for ``node``."""
    return Heartbeat(
        node_id=NodeID(node),
        sequence=sequence,
        sent_at=sent_at,
        status=status,
        version=version,
    )


def a_snapshot(*heartbeats: Heartbeat, observed_at: datetime = START) -> MembershipSnapshot:
    """Return a snapshot holding ``heartbeats``."""
    return MembershipSnapshot.of(heartbeats, observed_at=observed_at)


class FakeHeartbeatRepository:
    """An in-memory :class:`HeartbeatRepository`, for unit-level tests.

    Satisfies the port structurally. Repository *integration* is covered
    against a real Redis implementation elsewhere; this exists so the
    publisher and monitor can be tested without a store at all, and so
    failures can be provoked on demand.
    """

    __slots__ = ("fail_on_publish", "fail_on_scan", "published", "scans", "stored")

    def __init__(self) -> None:
        self.stored: dict[NodeID, Heartbeat] = {}
        self.published: list[Heartbeat] = []
        self.scans = 0
        self.fail_on_publish: Exception | None = None
        self.fail_on_scan: Exception | None = None

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Record ``heartbeat`` as its node's latest signal."""
        if self.fail_on_publish is not None:
            raise self.fail_on_publish
        self.stored[heartbeat.node_id] = heartbeat
        self.published.append(heartbeat)

    async def load_heartbeat(self, node_id: NodeID) -> Heartbeat | None:
        """Return ``node_id``'s heartbeat, if stored."""
        return self.stored.get(node_id)

    async def delete_heartbeat(self, node_id: NodeID) -> None:
        """Remove ``node_id``'s heartbeat, standing in for a TTL expiry."""
        self.stored.pop(node_id, None)

    async def latest_for_all(self) -> tuple[Heartbeat, ...]:
        """Return every stored heartbeat."""
        self.scans += 1
        if self.fail_on_scan is not None:
            raise self.fail_on_scan
        return tuple(self.stored.values())


class Node:
    """One crawler node's share of the observation layer.

    Publisher and monitor over a shared repository, as the composition root
    assembles them — so a test can run several against one store and watch
    them see each other.
    """

    __slots__ = ("clock", "monitor", "node_id", "publisher")

    def __init__(
        self,
        node: str,
        repository: RedisHeartbeatRepository | FakeHeartbeatRepository,
        *,
        clock: FakeClock | None = None,
        version: str = "1.2.3",
    ) -> None:
        self.node_id = NodeID(node)
        self.clock = clock if clock is not None else FakeClock()
        self.publisher = HeartbeatPublisher(
            repository, self.node_id, version=version, clock=self.clock
        )
        self.monitor = MembershipMonitor(repository, clock=self.clock)


def a_repository(
    provider: RedisConnectionProvider, policy: RetryPolicy, *, ttl_seconds: float = 30.0
) -> RedisHeartbeatRepository:
    """Return a Redis-backed heartbeat repository for integration tests."""
    return RedisHeartbeatRepository(provider, policy, ttl_seconds=ttl_seconds)


type Task = Callable[[], Awaitable[object]]


def counting_task(counter: list[int]) -> Task:
    """Return a task that appends to ``counter`` each time it runs."""

    async def run() -> None:
        counter.append(len(counter) + 1)

    return run
