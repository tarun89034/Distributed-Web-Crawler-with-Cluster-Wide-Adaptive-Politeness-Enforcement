"""Operational read models: checks, reports, and what a stop did.

Everything here answers a question an operator asks rather than a question
the crawl asks. Nothing in this module influences a crawl decision, and
nothing in the crawl path reads it — which is the property that makes it safe
to poll, render, and expose over HTTP.

One check type serves four surfaces. Startup validation, liveness, readiness,
and configuration diagnostics all produce the same shape — a named thing that
was looked at, an outcome, and a sentence saying what was found — so they
share :class:`OperationalCheck` and differ only in which checks they run and
how the overall verdict is derived from them. Four near-identical types would
have meant four renderers and four chances for them to disagree about what
"failed" looks like.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from crawler.core.domain import CheckStatus, HealthStatus, ShutdownPhase


@dataclass(frozen=True, slots=True, kw_only=True)
class OperationalCheck:
    """One thing that was looked at, and what was found.

    Attributes:
        name: What was checked, in ``lower-kebab`` so it reads the same in a
            log field, a JSON key, and a metric label.
        status: What the check concluded.
        detail: One sentence an operator can act on. Written for somebody who
            does not have the source open — "cannot reach redis at
            localhost:6379" rather than "connection failed".
        critical: Whether a failure here means the node cannot work at all.
            A non-critical failure degrades; a critical one is fatal. The
            distinction is the whole difference between ``DEGRADED`` and
            ``UNHEALTHY``, and it belongs to the check rather than to the
            reader, because only the check knows what it was looking at.
        remedy: What to do about it, when there is something specific to say.
            ``None`` when the detail is already the whole story.
        duration_seconds: How long the check took. Worth having for the ones
            that touch the network: a Redis check that passes slowly is a
            different situation from one that passes instantly.
    """

    name: str
    status: CheckStatus
    detail: str
    critical: bool = True
    remedy: str | None = None
    duration_seconds: float = 0.0

    @property
    def passed(self) -> bool:
        """Whether the check found what it expected."""
        return self.status is CheckStatus.PASSED

    @property
    def failed(self) -> bool:
        """Whether the check found a fault."""
        return self.status is CheckStatus.FAILED

    @property
    def warned(self) -> bool:
        """Whether the check found something worth saying."""
        return self.status is CheckStatus.WARNED

    @property
    def skipped(self) -> bool:
        """Whether the check did not run."""
        return self.status is CheckStatus.SKIPPED

    @property
    def blocks_startup(self) -> bool:
        """Whether this finding should stop a node from starting.

        Only a critical failure does. A warning never blocks startup, because
        a node that refuses to start over a debatable setting is a node that
        cannot be deployed during an incident.
        """
        return self.failed and self.critical


@dataclass(frozen=True, slots=True, kw_only=True)
class CheckReport:
    """The result of running a set of checks, and the verdict they imply.

    Attributes:
        kind: Which surface produced this — ``startup``, ``health``,
            ``readiness``, ``configuration``. Carried so a record read out of
            a log says what question it was answering.
        checked_at: When the checks ran.
        checks: What was looked at, in the order it was looked at. Order is
            preserved rather than sorted, because the sequence is itself
            informative: checks run cheapest-first, so the first failure is
            usually the cause and the ones after it the consequences.
        duration_seconds: How long the whole set took.
    """

    kind: str
    checked_at: datetime
    checks: tuple[OperationalCheck, ...] = ()
    duration_seconds: float = 0.0

    @property
    def status(self) -> HealthStatus:
        """The verdict these checks imply.

        A critical failure is ``UNHEALTHY``: something the node cannot work
        without is broken. A non-critical failure, or any warning, is
        ``DEGRADED``: the node works and something is wrong. Everything else
        is ``HEALTHY``.

        Skipped checks never affect the verdict. A check that did not apply
        is not evidence in either direction, and letting it count either way
        would make a node's health depend on which optional features it
        happened to configure.
        """
        if any(check.blocks_startup for check in self.checks):
            return HealthStatus.UNHEALTHY
        if any(check.failed or check.warned for check in self.checks):
            return HealthStatus.DEGRADED
        return HealthStatus.HEALTHY

    @property
    def ok(self) -> bool:
        """Whether nothing failed. Warnings are not failures."""
        return not any(check.failed for check in self.checks)

    @property
    def can_start(self) -> bool:
        """Whether a node may start with these results."""
        return not any(check.blocks_startup for check in self.checks)

    @property
    def failures(self) -> tuple[OperationalCheck, ...]:
        """Every check that found a fault, in the order it ran."""
        return tuple(check for check in self.checks if check.failed)

    @property
    def warnings(self) -> tuple[OperationalCheck, ...]:
        """Every check that found something worth saying."""
        return tuple(check for check in self.checks if check.warned)

    @property
    def counts(self) -> Mapping[CheckStatus, int]:
        """How many checks reached each outcome."""
        tally = dict.fromkeys(CheckStatus, 0)
        for check in self.checks:
            tally[check.status] += 1
        return MappingProxyType(tally)

    def check(self, name: str) -> OperationalCheck | None:
        """Return the check called ``name``, or ``None`` if it was not run."""
        for item in self.checks:
            if item.name == name:
                return item
        return None

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        tally = self.counts
        return (
            f"{self.kind}: {self.status.value} — "
            f"{tally[CheckStatus.PASSED]} passed, "
            f"{tally[CheckStatus.WARNED]} warned, "
            f"{tally[CheckStatus.FAILED]} failed, "
            f"{tally[CheckStatus.SKIPPED]} skipped"
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ReadinessReport:
    """Whether the node is ready to be sent traffic.

    Separate from health, and the distinction is the one orchestrators are
    built around. *Health* asks whether the process is working and should be
    left alone; *readiness* asks whether it has finished starting and should
    receive work. A node that is starting up is healthy and not ready, and
    conflating the two would have an orchestrator restart it for the crime of
    not having finished booting.

    The inverse case matters more. A node whose Redis has gone away is
    **degraded but still ready**: it can still serve the domains it holds and
    still accept forwarded envelopes, and taking it out of rotation would
    move its work onto peers that are talking to the same broken Redis.

    Attributes:
        checked_at: When readiness was evaluated.
        checks: The individual readiness conditions.
    """

    checked_at: datetime
    checks: tuple[OperationalCheck, ...] = ()

    @property
    def ready(self) -> bool:
        """Whether every condition that applies is satisfied.

        Skipped conditions count as satisfied. A node with no peers
        configured has no forwarding transport to get ready, and holding it
        out of service until an unused subsystem starts would never resolve.
        """
        return not any(check.failed for check in self.checks)

    @property
    def pending(self) -> tuple[str, ...]:
        """Names of the conditions not yet satisfied, in order."""
        return tuple(check.name for check in self.checks if check.failed)

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        if self.ready:
            return "ready"
        return f"not ready: waiting on {', '.join(self.pending)}"


@dataclass(frozen=True, slots=True, kw_only=True)
class PhaseRecord:
    """One completed phase of an orderly stop.

    Attributes:
        phase: Which phase this was.
        duration_seconds: How long it took.
        detail: What it did, in a sentence.
        errors: Anything that went wrong, described. A phase that reports
            errors still completed — shutdown does not abandon the remaining
            phases because one of them had trouble, since the phases after it
            are the ones that release resources.
    """

    phase: ShutdownPhase
    duration_seconds: float
    detail: str
    errors: tuple[str, ...] = ()

    @property
    def clean(self) -> bool:
        """Whether the phase completed without trouble."""
        return not self.errors


@dataclass(frozen=True, slots=True, kw_only=True)
class ShutdownReport:
    """What an orderly stop did, and what it could not save.

    The last thing a node writes, and the record an operator reads when
    asking whether a restart lost anything. It is deliberately explicit about
    loss: a shutdown that discarded queued work reports how much, because a
    stop that silently drops a hundred thousand URLs and a stop that drops
    none look identical in every other respect.

    Attributes:
        started_at: When the stop began.
        phases: Each phase, in the order it ran.
        discarded_frontier_entries: Queued URLs that did not survive. Always
            zero on a node with a durable frontier, however deep its queue:
            those URLs are journalled and the next process recovers them, so
            counting them here would report a loss that did not happen. On a
            node whose frontier is in memory it is the whole queue depth —
            the URLs are not lost to the crawl, since whichever node owns
            them rediscovers them, but the work already done to find them is.
        withdrew_heartbeat: Whether the node removed its own heartbeat before
            exiting. That turns a departure peers would have to *detect* into
            one they simply observe, which is the difference between
            rebalancing in one observation and rebalancing after the full
            unavailability threshold.
    """

    started_at: datetime
    phases: tuple[PhaseRecord, ...] = ()
    discarded_frontier_entries: int = 0
    withdrew_heartbeat: bool = False

    @property
    def duration_seconds(self) -> float:
        """How long the whole stop took."""
        return sum(phase.duration_seconds for phase in self.phases)

    @property
    def clean(self) -> bool:
        """Whether every phase completed without trouble."""
        return all(phase.clean for phase in self.phases)

    @property
    def errors(self) -> tuple[str, ...]:
        """Everything that went wrong, across every phase."""
        return tuple(error for phase in self.phases for error in phase.errors)

    @property
    def completed_phases(self) -> tuple[ShutdownPhase, ...]:
        """The phases that ran, in order."""
        return tuple(phase.phase for phase in self.phases)

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        state = "clean" if self.clean else f"{len(self.errors)} error(s)"
        return (
            f"shutdown {state} in {self.duration_seconds:.3f}s; "
            f"{self.discarded_frontier_entries} queued URL(s) discarded"
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class EffectiveConfiguration:
    """Every setting the node is actually running with, ready to be shown.

    "Effective" rather than "configured": it is the merge of what the
    environment supplied and what the defaults filled in, which is the thing
    an operator actually wants when a node is behaving unexpectedly. The
    commonest configuration bug is a variable that was never read — a typo in
    its name, a value set in the wrong place — and that bug is invisible in
    the environment and obvious here.

    Attributes:
        sections: Section name to setting name to rendered value. Values are
            strings because this exists to be *displayed*; anything comparing
            them should read the config objects instead.
        redacted: Names of settings whose values were withheld. Reported by
            name so the output says a secret exists and is set, without
            saying what it is — an operator needs to know a password was
            configured far more often than they need to know what it is.
    """

    sections: Mapping[str, Mapping[str, str]]
    redacted: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        # Copied and wrapped on construction, so the view cannot be changed
        # under a caller that is rendering it.
        frozen = {
            section: MappingProxyType(dict(settings))
            for section, settings in sorted(self.sections.items())
        }
        object.__setattr__(self, "sections", MappingProxyType(frozen))

    @property
    def setting_count(self) -> int:
        """How many settings are reported."""
        return sum(len(settings) for settings in self.sections.values())

    def value(self, section: str, name: str) -> str | None:
        """Return one rendered setting, or ``None`` if it is not reported."""
        return self.sections.get(section, {}).get(name)

    def lines(self) -> tuple[str, ...]:
        """Return ``section.name = value`` for every setting, in order."""
        return tuple(
            f"{section}.{name} = {value}"
            for section, settings in self.sections.items()
            for name, value in sorted(settings.items())
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class DiagnosticsReport:
    """Configuration as it will actually be used, plus what looks wrong.

    Attributes:
        report: The findings, as ordinary checks.
        configuration: What the node is running with.
    """

    report: CheckReport
    configuration: EffectiveConfiguration

    @property
    def ok(self) -> bool:
        """Whether nothing was found to be wrong."""
        return self.report.ok

    @property
    def findings(self) -> tuple[OperationalCheck, ...]:
        """Everything worth an operator's attention, in the order found."""
        return tuple(
            check
            for check in self.report.checks
            if check.status in {CheckStatus.WARNED, CheckStatus.FAILED}
        )


def build_report(
    kind: str,
    checks: Iterable[OperationalCheck],
    *,
    checked_at: datetime,
    duration_seconds: float = 0.0,
) -> CheckReport:
    """Return a :class:`CheckReport` over ``checks``.

    A helper rather than a constructor overload, so the report keeps a plain
    tuple field that a test can build by hand.
    """
    return CheckReport(
        kind=kind,
        checked_at=checked_at,
        checks=tuple(checks),
        duration_seconds=duration_seconds,
    )
