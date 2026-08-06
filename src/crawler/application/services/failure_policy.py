"""The :class:`FailurePolicy` — every tunable decision, in one place."""

from datetime import datetime, timedelta
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.config import FailureDetectionConfig
from crawler.core.domain import FailureState
from crawler.core.models import MembershipSnapshot
from crawler.core.value_objects import NodeID

#: The states from which a node may still be concluded unavailable. Reaching
#: ``UNAVAILABLE`` from ``HEALTHY`` is not in this set and never can be: the
#: transition table has no edge for it.
_MAY_BECOME_UNAVAILABLE: Final[frozenset[FailureState]] = frozenset(
    {FailureState.SUSPECTED, FailureState.UNAVAILABLE}
)


@final
class FailurePolicy:
    """Decides what an absence means. It observes nothing and changes nothing.

    Every judgement in this milestone is made here, and nothing else in it
    holds a threshold. That concentration is the design: thresholds are the
    part that gets argued about, tuned per deployment, and rewritten when the
    cluster grows, and a detector that also held them would have its state
    tracking rewritten every time a timeout moved.

    The policy is **pure** apart from reading the injected clock. It takes a
    state and some counts, and returns the next state. It has no history, no
    per-node storage, and no notion of a cluster — which is what makes the
    whole transition table testable as a table, with no snapshots to build
    and no observations to simulate.

    **Why detection is probabilistic.** Nothing here can establish that a
    node has failed, and the vocabulary avoids claiming it does. A node
    missing from an observation may be dead, restarting, briefly paused,
    partitioned away from *this* observer, or perfectly healthy behind a
    coordination store that timed out. Those are indistinguishable from
    outside — famously so; distinguishing them is impossible in an
    asynchronous network, which is the result the whole family of consensus
    protocols exists to work around. This policy does not work around it. It
    accepts that a verdict is a bet, and spends its configuration on making
    the bet cheap to be wrong about: several observations must agree before
    anything is said, a further run must agree before anything is done, and
    every conclusion reverses the instant the node is seen again.
    """

    __slots__ = ("_clock", "_config", "_liveness_timeout_seconds")

    def __init__(
        self,
        config: FailureDetectionConfig,
        *,
        liveness_timeout_seconds: float,
        clock: Clock | None = None,
    ) -> None:
        """Initialise the policy.

        Args:
            config: The thresholds. Already validated — in particular
                ``unavailable_threshold > suspect_threshold``, which is what
                makes the ``HEALTHY → UNAVAILABLE`` shortcut unreachable
                rather than merely unused.
            liveness_timeout_seconds: Wall-clock floor on eviction, from
                :class:`~crawler.core.config.HeartbeatConfig`. See
                :meth:`next_state` for why counting observations is not
                sufficient on its own.
            clock: Source of the current time, for the staleness checks that
                are not tied to an observation. Injected, never read from
                :func:`datetime.now`, so every test runs on a timeline it
                controls exactly.
        """
        self._config = config
        self._liveness_timeout_seconds = liveness_timeout_seconds
        self._clock = clock if clock is not None else system_clock

    @property
    def liveness_timeout_seconds(self) -> float:
        """Wall time a node must be absent for before it can be evicted."""
        return self._liveness_timeout_seconds

    @property
    def config(self) -> FailureDetectionConfig:
        """The thresholds this policy applies."""
        return self._config

    @property
    def enabled(self) -> bool:
        """Whether verdicts should be acted on at all."""
        return self._config.enabled

    @property
    def suspect_threshold(self) -> int:
        """Consecutive absences before a node is suspected."""
        return self._config.suspect_threshold

    @property
    def unavailable_threshold(self) -> int:
        """Consecutive absences before a node is concluded unavailable."""
        return self._config.unavailable_threshold

    @property
    def heartbeat_timeout(self) -> timedelta:
        """How stale a heartbeat may be and still count as present."""
        return timedelta(seconds=self._config.heartbeat_timeout_seconds)

    def is_present(self, snapshot: MembershipSnapshot, node_id: NodeID) -> bool:
        """Return whether ``node_id`` counts as present in ``snapshot``.

        Presence in the observation is necessary but not sufficient: the
        heartbeat must also be fresh. The two can differ whenever the store's
        TTL is generous relative to the publishing interval — the key is
        still there, but what it holds was written long enough ago that the
        node has plainly stopped publishing. Reading only key existence would
        wait out the TTL before noticing, which is a delay nobody chose and
        nobody can tune.

        Staleness is measured against the snapshot's own ``observed_at``, not
        against the clock. A snapshot is a closed fact, and judging it
        against a later "now" would mean the same snapshot gave different
        answers depending on when it was asked.
        """
        age = snapshot.age_of(node_id)
        return age is not None and age <= self._config.heartbeat_timeout_seconds

    def is_heartbeat_overdue(self, last_seen_at: datetime, *, at: datetime | None = None) -> bool:
        """Return whether a heartbeat sent at ``last_seen_at`` is now overdue.

        The clock-relative counterpart to :meth:`is_present`, for callers
        holding a timestamp rather than an observation — a status surface
        asking "is what I last heard still current?". ``at`` overrides the
        clock, so a caller that already has an authoritative instant does not
        introduce a second one.
        """
        moment = at if at is not None else self._clock()
        return (moment - last_seen_at) > self.heartbeat_timeout

    def next_state(
        self,
        current: FailureState | None,
        *,
        present: bool,
        missed_observations: int,
        absent_for_seconds: float | None = None,
    ) -> FailureState:
        """Return the state a node should hold after this observation.

        The complete transition table. Every edge in the state machine is one
        branch below, and there are no others:

        =================  =======  ==========================  ==================
        From               Present  Condition                   To
        =================  =======  ==========================  ==================
        ``None`` (unseen)  yes      —                           ``HEALTHY``
        ``None`` (unseen)  no       below suspect threshold     ``HEALTHY``
        ``None`` (unseen)  no       at suspect threshold        ``SUSPECTED``
        ``HEALTHY``        yes      —                           ``HEALTHY``
        ``HEALTHY``        no       below suspect threshold     ``HEALTHY``
        ``HEALTHY``        no       at suspect threshold        ``SUSPECTED``
        ``SUSPECTED``      yes      —                           ``RECOVERED``
        ``SUSPECTED``      no       below unavailable threshold ``SUSPECTED``
        ``SUSPECTED``      no       at unavailable threshold    ``UNAVAILABLE``
        ``UNAVAILABLE``    yes      —                           ``RECOVERED``
        ``UNAVAILABLE``    no       —                           ``UNAVAILABLE``
        ``RECOVERED``      yes      —                           ``HEALTHY``
        ``RECOVERED``      no       below suspect threshold     ``RECOVERED``
        ``RECOVERED``      no       at suspect threshold        ``SUSPECTED``
        =================  =======  ==========================  ==================

        **The two eviction conditions are both required.** Reaching
        ``UNAVAILABLE`` needs the observation count *and*
        ``absent_for_seconds >= liveness_timeout_seconds``. Counting
        observations alone would make the cluster's patience a function of
        how often it happens to look: shortening the monitor interval from
        ten seconds to one, a change nobody would think of as a policy
        change, would cut the time before eviction by ten. The wall-clock
        floor is what keeps "how long we wait for a peer" expressed in
        seconds, which is the unit it is actually reasoned about in. On the
        shipped defaults the floor never binds — four observations ten
        seconds apart is forty seconds against a fifteen-second timeout — and
        it exists for the deployments where the interval has been tuned down.

        Four properties are worth naming because they are what the table is
        shaped to guarantee:

        **A healthy node is never concluded unavailable in one step.** The
        only edge into ``UNAVAILABLE`` starts at ``SUSPECTED``, so a node
        always spends at least ``unavailable_threshold - suspect_threshold``
        observations visible-as-degraded before anything is taken from it.

        **Recovery is unconditional.** Every "present" row leads somewhere
        healthy. No amount of prior absence makes a node harder to accept
        back, because the evidence that it is publishing again is direct,
        while the evidence it had failed was always circumstantial.

        **``RECOVERED`` is a waypoint, not a destination.** It lasts exactly
        one observation, then becomes ``HEALTHY``. That is what makes "this
        node just came back" a thing that happens once rather than a
        condition someone has to remember to clear.

        Args:
            current: The node's present state, or ``None`` if it has never
                been judged. ``None`` is not ``HEALTHY``: a node the detector
                is meeting for the first time while it is already missing
                must be able to reach a verdict, which is why the unseen rows
                consult the thresholds rather than assuming health.
            present: Whether this observation saw it, fresh, per
                :meth:`is_present`.
            missed_observations: Consecutive observations it has now been
                absent from, including this one. Zero when ``present``.
            absent_for_seconds: Wall time since the node's last observed
                heartbeat. ``None`` means the caller is not measuring it, in
                which case the count alone decides — which is what makes the
                transition table above testable as a table, without a
                timeline. The detector always supplies a real figure.
        """
        if present:
            return self._state_after_being_seen(current)
        return self._state_after_being_missed(current, missed_observations, absent_for_seconds)

    def _state_after_being_seen(self, current: FailureState | None) -> FailureState:
        """Return the state of a node this observation saw."""
        if current is None or current is FailureState.HEALTHY:
            return FailureState.HEALTHY
        if current is FailureState.RECOVERED:
            # One observation as RECOVERED is the whole point of the state:
            # long enough to be reported, short enough that nothing has to
            # clear it.
            return FailureState.HEALTHY
        # SUSPECTED or UNAVAILABLE. Coming back is reported explicitly rather
        # than by silently reverting to HEALTHY, so an operator sees that an
        # absence ended and how long it lasted.
        return FailureState.RECOVERED

    def _state_after_being_missed(
        self,
        current: FailureState | None,
        missed_observations: int,
        absent_for_seconds: float | None,
    ) -> FailureState:
        """Return the state of a node this observation did not see."""
        if (
            current in _MAY_BECOME_UNAVAILABLE
            and missed_observations >= self._config.unavailable_threshold
            and self._absent_long_enough(absent_for_seconds)
        ):
            return FailureState.UNAVAILABLE
        if missed_observations >= self._config.suspect_threshold:
            # Reached from HEALTHY, from RECOVERED, and from never-seen. A
            # node still inside the suspect threshold stays where it is: an
            # absence that short is indistinguishable from a slow tick.
            return FailureState.SUSPECTED
        return current if current is not None else FailureState.HEALTHY

    def _absent_long_enough(self, absent_for_seconds: float | None) -> bool:
        """Return whether the wall-clock floor on eviction has been cleared.

        ``None`` clears it: a caller that supplies no duration is asking for
        the count alone, and imposing a floor it did not measure would be
        answering a question it did not ask.
        """
        return absent_for_seconds is None or absent_for_seconds >= self._liveness_timeout_seconds

    def participates_in_ring(self, state: FailureState) -> bool:
        """Return whether a node in ``state`` should hold domains.

        ``HEALTHY`` and ``RECOVERED`` always do; ``UNAVAILABLE`` never does.
        ``SUSPECTED`` is the configurable one, and the trade-off it names is
        real in both directions:

        **Keeping suspected nodes (the default).** The ring is left alone
        while the cluster is merely unsure. A node being redeployed, paused,
        or briefly slow keeps its domains and picks them straight back up.
        The cost is that its domains go uncrawled for the length of the
        suspicion — work is delayed, never lost, because the frontier entries
        for those domains stay where they are and the URLs are neither
        dropped nor duplicated.

        **Dropping them.** Domains move as soon as the cluster is unsure,
        so a real failure costs a shorter stall. The cost is churn: every
        transient blip reassigns roughly ``1/N`` of domains twice — once
        away, once back — and each reassignment invalidates the politeness
        state and in-memory frontier of two nodes. On any network where
        suspicion is often wrong, this trades a bounded delay for unbounded
        thrash, which is why it is not the default.
        """
        if state is FailureState.SUSPECTED:
            return self._config.keep_suspected_in_ring
        return state is not FailureState.UNAVAILABLE

    def describe_absence(
        self,
        missed_observations: int,
        state: FailureState,
        *,
        absent_for_seconds: float | None = None,
    ) -> str:
        """Return the reason text for a transition caused by an absence.

        An eviction names *both* conditions it had to satisfy, because an
        operator asking "why now?" is usually asking which of the two was
        still outstanding a moment ago.
        """
        missing = f"missing from {missed_observations} consecutive observations"
        if state is not FailureState.UNAVAILABLE:
            return f"{missing} (threshold {self._config.suspect_threshold})"
        silent = "" if absent_for_seconds is None else f", silent for {absent_for_seconds:.1f}s"
        return (
            f"{missing} (threshold {self._config.unavailable_threshold}){silent}; "
            f"liveness timeout {self._liveness_timeout_seconds:.1f}s elapsed"
        )

    def describe_presence(self, previous: FailureState | None) -> str:
        """Return the reason text for a transition caused by being seen."""
        if previous is None:
            return "observed for the first time"
        if previous in _MAY_BECOME_UNAVAILABLE:
            return f"observed again after being {previous.value}"
        return "observed with a fresh heartbeat"

    def __repr__(self) -> str:
        return (
            f"FailurePolicy(enabled={self._config.enabled}, "
            f"suspect_threshold={self._config.suspect_threshold}, "
            f"unavailable_threshold={self._config.unavailable_threshold}, "
            f"heartbeat_timeout_seconds={self._config.heartbeat_timeout_seconds})"
        )
