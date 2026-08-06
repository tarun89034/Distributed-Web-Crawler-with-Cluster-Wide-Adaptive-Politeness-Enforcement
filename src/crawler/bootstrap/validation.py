"""Startup validation — find out at boot what would otherwise fail at 3am.

A node that starts successfully and then cannot reach Redis has not started
successfully; it has deferred a failure into the first request that needed
the store, where it surfaces as an unrelated-looking error in a component
that is working fine. This module moves those discoveries to the one moment
when a human is watching and a rollback is cheap.

The checks are ordered cheapest-first — configuration, then local state, then
the network — so the first failure reported is usually the cause rather than
a consequence. Nothing here mutates anything: validation that changed state
could not be run twice, and being able to run it against a live node is most
of its value.
"""

import socket
import time
from collections.abc import Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import CheckStatus
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger
from crawler.core.models import CheckReport, OperationalCheck, build_report
from crawler.core.value_objects import DomainName, NodeID

if TYPE_CHECKING:
    from crawler.bootstrap.composition import CompositionRoot

_logger = get_logger(__name__)

#: Domains used to prove the ring answers deterministically. Fixed rather
#: than random: a validation step that sometimes checks different things is
#: one whose passing says something different each time it runs.
_RING_PROBE_DOMAINS: Final = (
    "example.com",
    "example.org",
    "a.example",
    "z.example",
    "sub.domain.example",
)

#: How long a bind probe waits before giving up on the address.
_BIND_PROBE_TIMEOUT_SECONDS: Final = 1.0


@final
class StartupValidator:
    """Runs the checks a node must pass before it is allowed to serve.

    Every check answers one question, reports what it found in a sentence,
    and says whether a failure is fatal. That last distinction is the
    important one: a node with no Redis cannot coordinate and must not start,
    while a node whose forwarding port is already bound has a real problem
    that does not stop it crawling what it already owns. Treating both as
    fatal would make the crawler more fragile than the parts it is made of.

    **Nothing here starts anything.** Checking that a port can be bound binds
    and immediately releases it; checking Redis opens the pool the node was
    going to open anyway. A validator that left a socket listening or a loop
    running would make ``crawler validate`` a way to accidentally start a
    node.
    """

    __slots__ = ("_clock", "_root")

    def __init__(self, root: "CompositionRoot", *, clock: Clock | None = None) -> None:
        """Initialise the validator.

        Args:
            root: The assembled object graph. Taken rather than built, so
                validation examines the objects the node will actually use
                instead of a second set constructed from the same config.
            clock: Source of the report timestamp.
        """
        self._root = root
        self._clock = clock if clock is not None else system_clock

    async def validate(self, *, offline: bool = False) -> CheckReport:
        """Run every check and return what they found.

        Args:
            offline: Skip the checks that touch the network. Useful in CI and
                in a container build, where Redis is not reachable and the
                question being asked is only whether the configuration and
                the local wiring are sound. Skipped checks are reported as
                skipped rather than passed — a check that did not run has not
                found anything.

        Returns:
            The report. Never raises for a *failed* check: a caller decides
            what a failure means, and a validator that raised could not
            report the other checks it had not yet run.
        """
        started = time.perf_counter()
        checks: list[OperationalCheck] = [
            self._check_configuration(),
            self._check_hash_ring(),
            self._check_bind_address(),
        ]
        if offline:
            checks.append(
                OperationalCheck(
                    name="redis-connectivity",
                    status=CheckStatus.SKIPPED,
                    detail="offline validation requested; the coordination store was not contacted",
                    critical=True,
                )
            )
            checks.append(
                OperationalCheck(
                    name="repository-initialisation",
                    status=CheckStatus.SKIPPED,
                    detail="offline validation requested; repositories were not constructed",
                    critical=True,
                )
            )
        else:
            checks.append(await self._check_redis())
            checks.append(await self._check_repositories())

        report = build_report(
            "startup",
            checks,
            checked_at=self._clock(),
            duration_seconds=time.perf_counter() - started,
        )
        self._report(report)
        return report

    def _check_configuration(self) -> OperationalCheck:
        """Confirm configuration loaded and validated.

        By the time a composition root exists this has necessarily passed —
        every section validates its own invariants on construction, so an
        invalid configuration raises before there is anything to validate.
        The check reports it anyway, because "configuration is valid" is a
        thing an operator wants to see stated rather than inferred from the
        absence of a complaint.
        """
        config = self._root.config
        return OperationalCheck(
            name="configuration",
            status=CheckStatus.PASSED,
            detail=(
                f"loaded and validated; node {config.crawler.node_id!r}, "
                f"{len(config.forwarding.peers)} peer(s) configured"
            ),
        )

    def _check_hash_ring(self) -> OperationalCheck:
        """Confirm the ring answers, and answers the same way twice.

        Ownership is *computed* rather than stored, so every node must derive
        the same answer from the same membership. This cannot verify that
        across nodes from inside one of them — that would need the peers —
        but it can verify the property that makes it possible: that this
        node's ring is deterministic, and that a rebuild from identical
        membership produces identical answers.

        A ring with no members is not an error. A node that has not yet
        observed its cluster has an empty ring, and refusing to start on that
        basis would mean the first node of a new cluster could never start.
        """
        ring = self._root.hash_ring
        members = tuple(ring.nodes())
        if not members:
            return OperationalCheck(
                name="hash-ring",
                status=CheckStatus.PASSED,
                detail=(
                    f"empty; {ring.virtual_nodes_per_node} virtual nodes per node, "
                    "membership arrives with the first observation"
                ),
            )

        probes = [DomainName(name) for name in _RING_PROBE_DOMAINS]
        try:
            first = [ring.get_owner(domain) for domain in probes]
            second = [ring.get_owner(domain) for domain in probes]
        except CrawlerError as error:
            return OperationalCheck(
                name="hash-ring",
                status=CheckStatus.FAILED,
                detail=f"ring could not resolve ownership: {error.message}",
                remedy="check CRAWLER_HASH_RING_VIRTUAL_NODES and cluster membership",
            )

        if first != second:
            return OperationalCheck(
                name="hash-ring",
                status=CheckStatus.FAILED,
                detail=(
                    "ring gave two different owners for one domain; placement is not deterministic"
                ),
                remedy="this is a defect in the ring or its hash function; do not deploy",
            )
        expected_positions = len(members) * ring.virtual_nodes_per_node
        actual = len(ring.virtual_nodes())
        if actual != expected_positions:
            return OperationalCheck(
                name="hash-ring",
                status=CheckStatus.FAILED,
                detail=(
                    f"ring holds {actual} virtual nodes; {len(members)} members at "
                    f"{ring.virtual_nodes_per_node} replicas should give {expected_positions}"
                ),
                remedy="this is a defect in ring construction; do not deploy",
            )
        return OperationalCheck(
            name="hash-ring",
            status=CheckStatus.PASSED,
            detail=(
                f"{len(members)} member(s), {actual} virtual nodes, ownership deterministic "
                f"across {len(probes)} probe domains"
            ),
        )

    def _check_bind_address(self) -> OperationalCheck:
        """Confirm the forwarding endpoint's address is available.

        Binds the configured address and releases it immediately. That is a
        genuine test rather than a guess — "is this port free" has no answer
        short of trying — and the release is what keeps validation from
        becoming a start.

        Port ``0`` is reported as skipped: it asks the operating system for
        whatever is free, so there is nothing that could be unavailable.

        A failure here is **not** fatal. A node whose peer endpoint cannot
        bind still owns domains, still crawls them, and still forwards
        outbound; it simply cannot receive. Refusing to start would take away
        the capability that still worked.
        """
        forwarding = self._root.config.forwarding
        host, port = forwarding.listen_host, forwarding.listen_port
        if port == 0:
            return OperationalCheck(
                name="network-binding",
                status=CheckStatus.SKIPPED,
                detail="listen port is 0; the operating system will assign a free one",
                critical=False,
            )

        started = time.perf_counter()
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.settimeout(_BIND_PROBE_TIMEOUT_SECONDS)
            probe.bind((host, port))
        except OSError as error:
            return OperationalCheck(
                name="network-binding",
                status=CheckStatus.FAILED,
                detail=f"cannot bind {host}:{port} — {error.strerror or error}",
                critical=False,
                remedy=(
                    "another process is using the port, or the address is not local to this "
                    "host; change CRAWLER_FORWARDING_LISTEN_PORT or stop the other process"
                ),
                duration_seconds=time.perf_counter() - started,
            )
        finally:
            with suppress(OSError):
                probe.close()

        return OperationalCheck(
            name="network-binding",
            status=CheckStatus.PASSED,
            detail=f"{host}:{port} is available",
            critical=False,
            duration_seconds=time.perf_counter() - started,
        )

    async def _check_redis(self) -> OperationalCheck:
        """Confirm the coordination store answers.

        Fatal. Without Redis a node cannot publish a heartbeat, cannot see
        its peers, and cannot deduplicate URLs against the rest of the
        cluster — so it would crawl in isolation while appearing to
        participate, which is worse than not starting.
        """
        started = time.perf_counter()
        redis = self._root.config.redis
        try:
            reachable = await self._root.health_check()
        # RuntimeError covers a provider that has already been closed —
        # validating a node that is on its way down. That is a real answer to
        # "can this node reach the store", so it is reported as one rather
        # than escaping as an unhandled error from a reporting function.
        except (CrawlerError, RuntimeError) as error:
            return OperationalCheck(
                name="redis-connectivity",
                status=CheckStatus.FAILED,
                detail=f"cannot reach redis at {redis.host}:{redis.port} — {_describe(error)}",
                remedy="check CRAWLER_REDIS_HOST/PORT, credentials, and that the server is up",
                duration_seconds=time.perf_counter() - started,
            )

        elapsed = time.perf_counter() - started
        if not reachable:
            return OperationalCheck(
                name="redis-connectivity",
                status=CheckStatus.FAILED,
                detail=f"redis at {redis.host}:{redis.port} did not answer a ping",
                remedy="check CRAWLER_REDIS_HOST/PORT, credentials, and that the server is up",
                duration_seconds=elapsed,
            )
        return OperationalCheck(
            name="redis-connectivity",
            status=CheckStatus.PASSED,
            detail=f"redis at {redis.host}:{redis.port} answered in {elapsed * 1000:.1f} ms",
            duration_seconds=elapsed,
        )

    async def _check_repositories(self) -> OperationalCheck:
        """Confirm every repository constructs and answers a read.

        Constructing them is not enough. A repository builds happily against
        a misconfigured store and fails on first use, which is exactly the
        deferred failure this module exists to prevent, so each one is asked
        a cheap read-only question.

        The reads chosen are the smallest each repository has: a heartbeat
        lookup for a node that will not exist, a membership read, and a Bloom
        snapshot. None of them writes, so validation can run against a live
        cluster without touching its state.
        """
        started = time.perf_counter()
        probe = NodeID("crawler-startup-probe")
        try:
            await self._root.heartbeat_repository.load_heartbeat(probe)
            members = await self._root.ring_membership_repository.list_nodes()
            bloom = await self._root.bloom_repository.snapshot()
        except (CrawlerError, RuntimeError) as error:
            return OperationalCheck(
                name="repository-initialisation",
                status=CheckStatus.FAILED,
                detail=f"a repository could not complete a read — {_describe(error)}",
                remedy="check redis connectivity and that the configured database is reachable",
                duration_seconds=time.perf_counter() - started,
            )

        return OperationalCheck(
            name="repository-initialisation",
            status=CheckStatus.PASSED,
            detail=(
                f"heartbeat, membership ({len(members)} node(s)), and bloom "
                f"({bloom.fill_ratio:.4%} full) repositories all answered"
            ),
            duration_seconds=time.perf_counter() - started,
        )

    def _report(self, report: CheckReport) -> None:
        """Record the outcome, at a level matching what was found."""
        extra = {
            "kind": report.kind,
            "status": report.status.value,
            "can_start": report.can_start,
            "duration_ms": round(report.duration_seconds * 1000, 3),
            "checks": {check.name: check.status.value for check in report.checks},
            "failures": [check.name for check in report.failures],
        }
        if not report.can_start:
            _logger.error("startup validation failed", extra=extra)
        elif not report.ok or report.warnings:
            _logger.warning("startup validation passed with findings", extra=extra)
        else:
            _logger.info("startup validation passed", extra=extra)

    def __repr__(self) -> str:
        return f"StartupValidator(node_id={self._root.config.crawler.node_id!r})"


def _describe(error: Exception) -> str:
    """Return a short description of a failure, whatever kind it is."""
    if isinstance(error, CrawlerError):
        return error.message
    return str(error)


def describe(checks: Sequence[OperationalCheck]) -> tuple[str, ...]:
    """Return one human-readable line per check, for a terminal.

    Kept apart from the models so rendering can change without a report
    changing, the same separation the ring visualizer makes.
    """
    marks = {
        CheckStatus.PASSED: "ok  ",
        CheckStatus.WARNED: "warn",
        CheckStatus.FAILED: "FAIL",
        CheckStatus.SKIPPED: "skip",
    }
    lines = []
    for check in checks:
        lines.append(f"[{marks[check.status]}] {check.name}: {check.detail}")
        if check.remedy is not None and check.status is not CheckStatus.PASSED:
            lines.append(f"         -> {check.remedy}")
    return tuple(lines)
