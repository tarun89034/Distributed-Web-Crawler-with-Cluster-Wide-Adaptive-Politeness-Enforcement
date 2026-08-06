"""Tests for adaptive crawl rate control (AIMD).

Nothing here waits. Clocks are injected, "slow" is a number on a constructed
result, and a ``429`` storm is a simulated server deciding to refuse. There
is no timing assertion in this file because there is no timing.

The convergence tests drive a real closed loop: the controller's rate decides
what the simulated server is asked for, the server's answer decides the next
rate. That makes convergence something observed rather than scripted.
"""

import inspect
import logging
from datetime import timedelta

import pytest

from crawler.core.config import ConfigLoader, MappingConfigSource, RateLimiterConfig
from crawler.core.domain import RateOutcome
from crawler.core.events import RateDecreased, RateIncreased, RetryAfterApplied
from crawler.core.exceptions import (
    ConfigurationError,
    FetchTimeoutError,
    NetworkError,
    RateLimiterError,
    ResponseTooLargeError,
    TooManyRedirectsError,
)
from crawler.core.interfaces import RateFeedbackSink, RatePolicy
from crawler.core.models import DomainRateState, RateFeedback, RateSnapshot
from crawler.core.value_objects import DomainName
from crawler.infrastructure.scheduling import (
    AdaptiveRatePolicy,
    ConstantRatePolicy,
    PolitenessController,
    RateController,
    RateFeedbackProcessor,
)
from tests.adaptive_support import (
    SITE,
    START,
    FakeClock,
    RecordingSink,
    SimulatedServer,
    a_config,
    a_controller,
    a_result,
    drive,
    feedback,
    rates,
    swings,
)

# The same AST guard the earlier milestones use. Scanning code tokens rather
# than raw text lets a docstring name a thing in order to say it is
# deliberately absent, while an import or attribute access still fails.
from tests.test_membership_invariant import code_tokens

OTHER = DomainName("other.example")


class TestAdditiveIncrease:
    """Rates rise slowly, and only on sustained evidence."""

    def test_one_success_does_not_increase(self) -> None:
        controller = a_controller(successes=3)
        controller.record(SITE, feedback())
        assert controller.current_rate(SITE) == 1.0

    def test_the_threshold_run_increases(self) -> None:
        controller = a_controller(successes=3, step=0.1)
        for _ in range(3):
            controller.record(SITE, feedback())
        assert controller.current_rate(SITE) == pytest.approx(1.1)

    def test_the_increase_is_additive_not_multiplicative(self) -> None:
        """The property that keeps an overshoot one step tall."""
        controller = a_controller(successes=1, step=0.25, rate=1.0)
        seen = [controller.record(SITE, feedback()) for _ in range(4)]
        assert seen == pytest.approx([1.25, 1.5, 1.75, 2.0])

    def test_the_run_resets_after_an_increase(self) -> None:
        """Earning one step banks no credit towards the next."""
        controller = a_controller(successes=3)
        for _ in range(3):
            controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_successes == 0

    def test_increases_stop_at_the_ceiling(self) -> None:
        controller = a_controller(successes=1, step=0.5, rate=1.0, maximum=2.0)
        for _ in range(20):
            controller.record(SITE, feedback())
        assert controller.current_rate(SITE) == 2.0

    def test_a_domain_at_the_ceiling_banks_no_hidden_run(self) -> None:
        """Otherwise raising the ceiling would produce an instant jump."""
        controller = a_controller(successes=2, step=0.5, rate=2.0, maximum=2.0)
        for _ in range(50):
            controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_successes < 2

    def test_a_congestion_signal_clears_the_run(self) -> None:
        """Recovery earns the full threshold again, from scratch."""
        controller = a_controller(successes=3)
        controller.record(SITE, feedback())
        controller.record(SITE, feedback())
        controller.record(SITE, feedback(RateOutcome.SERVER_ERROR))
        controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_successes == 1


class TestMultiplicativeDecrease:
    """Rates fall at once, on the first sign of trouble."""

    @pytest.mark.parametrize(
        "outcome",
        [RateOutcome.THROTTLED, RateOutcome.SERVER_ERROR, RateOutcome.TIMEOUT],
    )
    def test_one_congestion_signal_decreases(self, outcome: RateOutcome) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5)
        assert controller.record(SITE, feedback(outcome)) == pytest.approx(0.5)

    def test_the_decrease_is_multiplicative(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5, minimum=0.01)
        seen = [controller.record(SITE, feedback(RateOutcome.THROTTLED)) for _ in range(3)]
        assert seen == pytest.approx([0.5, 0.25, 0.125])

    def test_decreases_stop_at_the_floor(self) -> None:
        """A site that refuses everything must not be dropped silently."""
        controller = a_controller(rate=1.0, multiplier=0.5, minimum=0.2)
        for _ in range(50):
            controller.record(SITE, feedback(RateOutcome.THROTTLED))
        assert controller.current_rate(SITE) == 0.2

    def test_the_floor_is_still_reported(self) -> None:
        """The case worth paging on: backed off fully, still refused."""
        controller = a_controller(rate=0.2, multiplier=0.5, minimum=0.2)
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_failures == 1
        assert state.requests_per_second == 0.2

    def test_failures_accumulate_while_the_site_is_unhappy(self) -> None:
        controller = a_controller(rate=2.0, minimum=0.01)
        for _ in range(4):
            controller.record(SITE, feedback(RateOutcome.SERVER_ERROR))
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_failures == 4

    def test_a_success_clears_the_failure_run(self) -> None:
        controller = a_controller(rate=2.0)
        controller.record(SITE, feedback(RateOutcome.TIMEOUT))
        controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_failures == 0


class TestTheAsymmetry:
    """Probing costs one step; being wrong costs a factor."""

    def test_decreasing_is_faster_than_increasing(self) -> None:
        """The whole reason AIMD is safe on someone else's infrastructure."""
        controller = a_controller(rate=2.0, step=0.1, multiplier=0.5, successes=1, minimum=0.01)
        controller.record(SITE, feedback())
        after_increase = controller.current_rate(SITE)
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        after_decrease = controller.current_rate(SITE)

        gained = after_increase - 2.0
        lost = after_increase - after_decrease
        assert lost > gained * 5

    def test_recovery_from_a_decrease_takes_many_successes(self) -> None:
        controller = a_controller(rate=1.0, step=0.1, multiplier=0.5, successes=2, minimum=0.01)
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        assert controller.current_rate(SITE) == pytest.approx(0.5)

        observations = 0
        while controller.current_rate(SITE) < 1.0:
            controller.record(SITE, feedback())
            observations += 1
            assert observations < 100
        # Ten steps of 0.1 to climb back, each needing two successes.
        assert observations == 10


class TestLatency:
    """A slow success is not a failure, but it is not encouragement either."""

    def test_a_prompt_success_counts_towards_an_increase(self) -> None:
        controller = a_controller(successes=2, latency_threshold=2.0)
        controller.record(SITE, feedback(latency=0.1))
        controller.record(SITE, feedback(latency=0.1))
        assert controller.current_rate(SITE) > 1.0

    def test_a_slow_success_does_not(self) -> None:
        controller = a_controller(successes=2, latency_threshold=2.0)
        for _ in range(20):
            controller.record(SITE, feedback(latency=5.0))
        assert controller.current_rate(SITE) == 1.0

    def test_a_slow_success_does_not_decrease_either(self) -> None:
        """A site that is merely slow has not complained."""
        controller = a_controller(latency_threshold=2.0)
        controller.record(SITE, feedback(latency=60.0))
        assert controller.current_rate(SITE) == 1.0

    def test_a_slow_success_resets_the_run(self) -> None:
        controller = a_controller(successes=3, latency_threshold=2.0)
        controller.record(SITE, feedback(latency=0.1))
        controller.record(SITE, feedback(latency=0.1))
        controller.record(SITE, feedback(latency=9.0))
        state = controller.state_for(SITE)
        assert state is not None
        assert state.consecutive_successes == 0

    def test_the_threshold_boundary_is_inclusive(self) -> None:
        controller = a_controller(successes=1, latency_threshold=2.0)
        assert controller.record(SITE, feedback(latency=2.0)) > 1.0

    def test_unknown_latency_is_not_treated_as_slow(self) -> None:
        """The absence of a measurement is not a bad measurement."""
        controller = a_controller(successes=2)
        controller.record(SITE, feedback(latency=None))
        controller.record(SITE, feedback(latency=None))
        assert controller.current_rate(SITE) > 1.0


class TestClientErrors:
    """A 404 is a site coping. It is not a rate signal in either direction."""

    def test_it_does_not_decrease(self) -> None:
        controller = a_controller(rate=1.0)
        controller.record(SITE, feedback(RateOutcome.CLIENT_ERROR))
        assert controller.current_rate(SITE) == 1.0

    def test_a_wall_of_them_changes_nothing(self) -> None:
        controller = a_controller(rate=1.0, successes=2)
        for _ in range(50):
            controller.record(SITE, feedback(RateOutcome.CLIENT_ERROR))
        assert controller.current_rate(SITE) == 1.0

    def test_it_does_not_interrupt_a_success_run(self) -> None:
        """Broken links must not delay an increase the site had earned."""
        controller = a_controller(successes=3)
        controller.record(SITE, feedback())
        controller.record(SITE, feedback(RateOutcome.CLIENT_ERROR))
        controller.record(SITE, feedback())
        controller.record(SITE, feedback())
        assert controller.current_rate(SITE) > 1.0

    def test_it_is_still_counted_as_an_observation(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback(RateOutcome.CLIENT_ERROR))
        state = controller.state_for(SITE)
        assert state is not None
        assert state.observations == 1


class TestRetryAfter:
    """A site that asks in words is answered in both currencies."""

    def test_it_decreases_the_rate(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, feedback(RateOutcome.THROTTLED, retry_after=30.0))
        assert controller.current_rate(SITE) == pytest.approx(0.5)

    def test_it_decreases_even_on_an_otherwise_successful_response(self) -> None:
        """The header is the instruction; the status is not the whole story."""
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, feedback(RateOutcome.SUCCESS, retry_after=10.0))
        assert controller.current_rate(SITE) == pytest.approx(0.5)

    def test_the_deadline_is_recorded_on_the_state(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback(RateOutcome.THROTTLED, retry_after=60.0, at=START))
        state = controller.state_for(SITE)
        assert state is not None
        assert state.retry_after_until == START + timedelta(seconds=60)

    def test_zero_seconds_is_not_the_same_as_no_header(self) -> None:
        """A site asking for zero delay still asked, and is still slowed."""
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, feedback(RateOutcome.SUCCESS, retry_after=0.0))
        assert controller.current_rate(SITE) == pytest.approx(0.5)

    def test_a_negative_delay_is_rejected(self) -> None:
        controller = a_controller()
        with pytest.raises(RateLimiterError, match="retry-after"):
            controller.record(SITE, feedback(RateOutcome.THROTTLED, retry_after=-1.0))

    def test_a_rejected_observation_leaves_no_trace(self) -> None:
        """Validated before anything is recorded, not halfway through."""
        controller = a_controller()
        with pytest.raises(RateLimiterError):
            controller.record(SITE, feedback(RateOutcome.THROTTLED, retry_after=-1.0))
        assert controller.state_for(SITE) is None

    def test_enforcement_is_left_to_the_politeness_gate(self) -> None:
        """Two enforcers of one deadline would be two answers."""
        tokens = code_tokens(inspect.getsource(RateController))
        assert "register_retry_after" not in tokens
        assert "evaluate" not in tokens
        assert "reserve" not in tokens


class TestDomainIndependence:
    """A rate is a fact about one site. Nothing is shared or aggregated."""

    def test_one_domain_backing_off_does_not_slow_another(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5, minimum=0.01)
        for _ in range(5):
            controller.record(SITE, feedback(RateOutcome.THROTTLED))
        assert controller.current_rate(SITE) < 0.1
        assert controller.current_rate(OTHER) == 1.0

    def test_one_domain_speeding_up_does_not_speed_another(self) -> None:
        controller = a_controller(rate=1.0, successes=1, step=0.5)
        for _ in range(4):
            controller.record(SITE, feedback())
        assert controller.current_rate(SITE) > 1.0
        assert controller.current_rate(OTHER) == 1.0

    def test_states_are_kept_separately(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback())
        controller.record(OTHER, feedback(RateOutcome.TIMEOUT))
        here, there = controller.state_for(SITE), controller.state_for(OTHER)
        assert here is not None
        assert there is not None
        assert here.consecutive_successes == 1
        assert there.consecutive_failures == 1

    def test_an_unseen_domain_gets_the_starting_rate(self) -> None:
        controller = a_controller(rate=1.5)
        assert controller.current_rate(DomainName("never-seen.example")) == 1.5

    def test_reading_a_rate_creates_no_state(self) -> None:
        """Domains merely considered must not cost memory."""
        controller = a_controller()
        for index in range(1000):
            controller.current_rate(DomainName(f"site-{index}.example"))
        assert controller.tracked_domains == 0

    def test_state_is_created_only_by_an_observation(self) -> None:
        controller = a_controller()
        assert controller.state_for(SITE) is None
        controller.record(SITE, feedback())
        assert controller.state_for(SITE) is not None


class TestConvergence:
    """Driven against simulated servers, in a real closed loop."""

    def test_a_steady_server_is_crawled_at_its_capacity(self) -> None:
        server = SimulatedServer(capacity=2.0)
        controller = a_controller(rate=0.5, successes=2, step=0.1, maximum=5.0)
        trace = drive(controller, server, requests=200)

        final = rates(trace, last=40)
        assert all(rate <= 2.0 + 0.11 for rate in final)
        assert max(final) > 1.8

    def test_a_generous_server_is_crawled_at_the_ceiling(self) -> None:
        """Politeness is a promise; a fast site does not dissolve it."""
        server = SimulatedServer(capacity=1000.0)
        controller = a_controller(rate=1.0, successes=1, step=0.2, maximum=3.0)
        trace = drive(controller, server, requests=100)
        assert trace[-1] == 3.0

    def test_a_strict_server_drives_the_rate_down(self) -> None:
        server = SimulatedServer(capacity=0.3)
        controller = a_controller(rate=2.0, successes=3, step=0.1, minimum=0.05)
        trace = drive(controller, server, requests=120)
        assert trace[-1] <= 0.4

    def test_convergence_reduces_refusals_over_time(self) -> None:
        """The number the whole scheme exists to move."""
        server = SimulatedServer(capacity=1.0)
        controller = a_controller(rate=4.0, successes=3, step=0.05, minimum=0.05, maximum=5.0)
        drive(controller, server, requests=40)
        early = server.refusal_rate

        server.served = server.refused = 0
        drive(controller, server, requests=120)
        assert server.refusal_rate < early

    def test_the_rate_stays_bounded_after_converging(self) -> None:
        """A sawtooth, not a runaway: excursions are one step tall."""
        server = SimulatedServer(capacity=1.5)
        controller = a_controller(rate=1.0, successes=2, step=0.1, multiplier=0.5, minimum=0.05)
        trace = drive(controller, server, requests=250)

        settled = rates(trace, last=60)
        assert max(settled) - min(settled) <= 1.0

    def test_it_converges_from_below_and_from_above(self) -> None:
        """The resting point is a property of the site, not of where we start."""
        server_low = SimulatedServer(capacity=2.0)
        server_high = SimulatedServer(capacity=2.0)
        from_below = drive(
            a_controller(rate=0.2, successes=2, step=0.1, minimum=0.05),
            server_low,
            requests=200,
        )
        from_above = drive(
            a_controller(rate=4.0, successes=2, step=0.1, minimum=0.05),
            server_high,
            requests=200,
        )
        assert abs(from_below[-1] - from_above[-1]) < 1.0

    def test_it_is_deterministic(self) -> None:
        """No randomness anywhere: the same inputs give the same trace."""
        first = drive(
            a_controller(rate=1.0, successes=2), SimulatedServer(capacity=1.7), requests=80
        )
        second = drive(
            a_controller(rate=1.0, successes=2), SimulatedServer(capacity=1.7), requests=80
        )
        assert first == second


class TestStorms:
    """Sustained refusal, and what the crawler does about it."""

    def test_a_429_storm_drives_the_rate_to_the_floor(self) -> None:
        server = SimulatedServer(capacity=0.0, overload_status=429)
        controller = a_controller(rate=2.0, minimum=0.1)
        trace = drive(controller, server, requests=40)
        assert trace[-1] == 0.1

    def test_a_503_storm_drives_the_rate_to_the_floor(self) -> None:
        server = SimulatedServer(capacity=0.0, overload_status=503)
        controller = a_controller(rate=2.0, minimum=0.1)
        trace = drive(controller, server, requests=40)
        assert trace[-1] == 0.1

    def test_a_storm_never_drives_the_rate_to_zero(self) -> None:
        """Zero would be a block, not a rate, and nothing would report it."""
        server = SimulatedServer(capacity=0.0)
        controller = a_controller(rate=2.0, minimum=0.05)
        drive(controller, server, requests=200)
        assert controller.current_rate(SITE) == 0.05

    def test_a_storm_reaches_the_floor_quickly(self) -> None:
        """Halving means logarithmically few requests, not linearly many."""
        server = SimulatedServer(capacity=0.0)
        controller = a_controller(rate=2.0, minimum=0.1, multiplier=0.5)
        trace = drive(controller, server, requests=20)
        # 2.0 -> 1 -> .5 -> .25 -> .125 -> floor: five observations.
        assert trace[4] == 0.1

    def test_a_timeout_storm_behaves_like_a_503_storm(self) -> None:
        controller = a_controller(rate=2.0, minimum=0.1)
        for _ in range(20):
            controller.record(SITE, feedback(RateOutcome.TIMEOUT))
        assert controller.current_rate(SITE) == 0.1

    def test_recovery_after_a_storm_climbs_back(self) -> None:
        """A site that recovers is crawled properly again, without a restart."""
        controller = a_controller(rate=2.0, minimum=0.1, successes=2, step=0.1, maximum=3.0)
        for _ in range(20):
            controller.record(SITE, feedback(RateOutcome.SERVER_ERROR))
        assert controller.current_rate(SITE) == 0.1

        for _ in range(60):
            controller.record(SITE, feedback())
        assert controller.current_rate(SITE) > 1.0

    def test_recovery_is_gradual_rather_than_immediate(self) -> None:
        """Snapping back to the old rate would repeat the mistake at once."""
        controller = a_controller(rate=2.0, minimum=0.1, successes=2, step=0.1)
        for _ in range(20):
            controller.record(SITE, feedback(RateOutcome.THROTTLED))
        floor = controller.current_rate(SITE)

        controller.record(SITE, feedback())
        controller.record(SITE, feedback())
        assert controller.current_rate(SITE) == pytest.approx(floor + 0.1)


class TestStability:
    """Convergence, not hunting."""

    def test_no_single_adjustment_is_large_once_increasing(self) -> None:
        controller = a_controller(rate=1.0, successes=2, step=0.1, maximum=5.0)
        trace = drive(controller, SimulatedServer(capacity=1000.0), requests=100)
        assert max(swings(trace)) == pytest.approx(0.1)

    def test_a_steady_server_produces_few_adjustments(self) -> None:
        """A domain adjusting constantly is hunting, not converged."""
        server = SimulatedServer(capacity=1.0, tolerance=0.5)
        controller = a_controller(rate=1.0, successes=5, step=0.05, minimum=0.05)
        drive(controller, server, requests=200)
        state = controller.state_for(SITE)
        assert state is not None
        assert state.adjustments < 60

    def test_requiring_more_successes_produces_fewer_increases(self) -> None:
        """The dial that trades convergence speed for steadiness."""
        eager = a_controller(rate=1.0, successes=1, step=0.05, maximum=9.0)
        patient = a_controller(rate=1.0, successes=10, step=0.05, maximum=9.0)
        for _ in range(100):
            eager.record(SITE, feedback())
            patient.record(SITE, feedback())

        quick, slow = eager.state_for(SITE), patient.state_for(SITE)
        assert quick is not None
        assert slow is not None
        assert quick.increases > slow.increases * 5

    def test_the_rate_never_leaves_the_configured_range(self) -> None:
        """Asserted over a long adversarial run, not at a single point."""
        controller = a_controller(rate=1.0, minimum=0.2, maximum=2.0, step=0.3, multiplier=0.4)
        outcomes = [
            RateOutcome.SUCCESS,
            RateOutcome.SUCCESS,
            RateOutcome.THROTTLED,
            RateOutcome.SUCCESS,
            RateOutcome.TIMEOUT,
            RateOutcome.SERVER_ERROR,
            RateOutcome.CLIENT_ERROR,
        ]
        for index in range(500):
            rate = controller.record(SITE, feedback(outcomes[index % len(outcomes)]))
            assert 0.2 <= rate <= 2.0


class TestTheSnapshot:
    """The read model for what has been learned."""

    def test_it_reports_every_tracked_domain(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback())
        controller.record(OTHER, feedback())
        assert controller.snapshot().tracked_domains == (SITE, OTHER)

    def test_it_is_empty_before_anything_is_observed(self) -> None:
        snapshot = a_controller().snapshot()
        assert snapshot.domain_count == 0
        assert snapshot.mean_rate is None

    def test_it_reports_the_bounds(self) -> None:
        snapshot = a_controller(minimum=0.3, maximum=4.0).snapshot()
        assert snapshot.minimum_rate == 0.3
        assert snapshot.maximum_rate == 4.0

    def test_it_names_domains_that_are_backing_off(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        controller.record(OTHER, feedback())
        assert controller.snapshot().backing_off == (SITE,)

    def test_it_names_domains_pinned_at_the_floor(self) -> None:
        controller = a_controller(rate=1.0, minimum=0.5)
        for _ in range(10):
            controller.record(SITE, feedback(RateOutcome.THROTTLED))
        controller.record(OTHER, feedback())
        assert controller.snapshot().at_minimum == (SITE,)

    def test_it_is_immutable(self) -> None:
        controller = a_controller()
        controller.record(SITE, feedback())
        snapshot = controller.snapshot()
        with pytest.raises(TypeError):
            snapshot.domains[OTHER] = snapshot.domains[SITE]  # type: ignore[index]

    def test_it_does_not_alias_the_live_state(self) -> None:
        """A snapshot must still mean what it meant when it was taken."""
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, feedback())
        before = controller.snapshot()
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        state = before.state_for(SITE)
        assert state is not None
        assert state.requests_per_second == 1.0

    def test_an_untracked_domain_has_no_state(self) -> None:
        assert a_controller().snapshot().state_for(SITE) is None

    def test_the_mean_is_across_tracked_domains(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        controller.record(OTHER, feedback())
        mean = controller.snapshot().mean_rate
        assert mean == pytest.approx(0.75)


class TestDomainState:
    """Each domain's record describes it completely."""

    def test_it_carries_every_documented_field(self) -> None:
        fields = set(DomainRateState.__dataclass_fields__)
        assert {
            "requests_per_second",
            "burst_capacity",
            "last_adjusted_at",
            "consecutive_successes",
            "consecutive_failures",
        } <= fields

    def test_burst_capacity_comes_from_configuration(self) -> None:
        controller = RateController(a_config(burst=9), clock=FakeClock())
        controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.burst_capacity == 9

    def test_burst_capacity_is_not_adapted(self) -> None:
        """Two dials chasing one signal would fight each other."""
        controller = RateController(a_config(burst=5, minimum=0.01), clock=FakeClock())
        for outcome in (RateOutcome.SUCCESS, RateOutcome.THROTTLED, RateOutcome.TIMEOUT):
            for _ in range(10):
                controller.record(SITE, feedback(outcome))
            state = controller.state_for(SITE)
            assert state is not None
            assert state.burst_capacity == 5

    def test_the_adjustment_timestamp_comes_from_the_injected_clock(self) -> None:
        clock = FakeClock()
        controller = a_controller(clock, successes=1)
        clock.advance(500)
        controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert state.last_adjusted_at == START + timedelta(seconds=500)

    def test_it_has_no_adjustment_timestamp_before_the_rate_moves(self) -> None:
        controller = a_controller(successes=5)
        controller.record(SITE, feedback())
        state = controller.state_for(SITE)
        assert state is not None
        assert not state.has_adjusted

    def test_it_counts_adjustments_in_both_directions(self) -> None:
        controller = a_controller(successes=1, minimum=0.01)
        controller.record(SITE, feedback())
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        state = controller.state_for(SITE)
        assert state is not None
        assert (state.increases, state.decreases, state.adjustments) == (1, 1, 2)

    def test_reset_forgets_a_domain(self) -> None:
        controller = a_controller(rate=1.0)
        controller.record(SITE, feedback(RateOutcome.THROTTLED))
        assert controller.current_rate(SITE) < 1.0
        controller.reset(SITE)
        assert controller.current_rate(SITE) == 1.0
        assert controller.state_for(SITE) is None


class TestClassification:
    """Responses become outcomes in exactly one place."""

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            (200, RateOutcome.SUCCESS),
            (204, RateOutcome.SUCCESS),
            (301, RateOutcome.SUCCESS),
            (304, RateOutcome.SUCCESS),
            (400, RateOutcome.CLIENT_ERROR),
            (403, RateOutcome.CLIENT_ERROR),
            (404, RateOutcome.CLIENT_ERROR),
            (429, RateOutcome.THROTTLED),
            (500, RateOutcome.SERVER_ERROR),
            (502, RateOutcome.SERVER_ERROR),
            (503, RateOutcome.SERVER_ERROR),
        ],
    )
    def test_statuses_map_as_documented(self, status: int, expected: RateOutcome) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.classify(a_result(status)).outcome is expected

    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            (FetchTimeoutError("slow"), RateOutcome.TIMEOUT),
            (ResponseTooLargeError("huge"), RateOutcome.CLIENT_ERROR),
            (TooManyRedirectsError("loop"), RateOutcome.CLIENT_ERROR),
            (NetworkError("refused"), RateOutcome.SERVER_ERROR),
        ],
    )
    def test_failures_map_as_documented(self, error: NetworkError, expected: RateOutcome) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.classify_failure(error).outcome is expected

    def test_our_own_limits_are_not_blamed_on_the_site(self) -> None:
        """Refusing a 500 MB body must not throttle the crawler."""
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert not processor.classify_failure(ResponseTooLargeError("huge")).is_congestion

    def test_latency_and_status_travel_with_the_outcome(self) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        observation = processor.classify(a_result(503, latency=1.25))
        assert observation.latency_seconds == 1.25
        assert observation.status_code == 503

    def test_the_observation_is_stamped_from_the_result(self) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        moment = START + timedelta(seconds=99)
        assert processor.classify(a_result(200, at=moment)).observed_at == moment

    def test_the_controller_never_reads_a_status_code(self) -> None:
        """One classifier, so a second cannot disagree with it."""
        tokens = code_tokens(inspect.getsource(RateController))
        assert "status_code" not in tokens


class TestRetryAfterParsing:
    """Both header forms, and what an unreadable one means."""

    def test_a_delay_in_seconds(self) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.classify(a_result(429, retry_after="120")).retry_after_seconds == 120.0

    def test_an_http_date(self) -> None:
        """The half of the specification a naive parser silently ignores."""
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        observation = processor.classify(
            a_result(503, retry_after="Wed, 05 Aug 2026 15:01:00 GMT", at=START)
        )
        assert observation.retry_after_seconds == pytest.approx(60.0)

    def test_a_date_in_the_past_is_zero_rather_than_negative(self) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        observation = processor.classify(
            a_result(503, retry_after="Wed, 05 Aug 2026 14:00:00 GMT", at=START)
        )
        assert observation.retry_after_seconds == 0.0

    def test_an_unreadable_header_is_treated_as_absent(self) -> None:
        """Never as zero, which would read as permission to continue."""
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.classify(a_result(429, retry_after="soon")).retry_after_seconds is None

    def test_an_absurd_delay_is_capped(self) -> None:
        processor = RateFeedbackProcessor(
            RecordingSink(), clock=FakeClock(), max_retry_after_seconds=3600.0
        )
        assert processor.classify(a_result(429, retry_after="999999")).retry_after_seconds == 3600.0

    def test_no_header_means_none(self) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.classify(a_result(429)).retry_after_seconds is None

    def test_an_unreadable_header_is_reported(self, caplog: pytest.LogCaptureFixture) -> None:
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            processor.classify(a_result(429, retry_after="whenever"))
        assert any("retry-after" in record.message for record in caplog.records)


class TestDelivery:
    """The processor reports the outcome and registers the deadline."""

    def test_it_reports_every_observation(self) -> None:
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process(SITE, a_result(200))
        processor.process(SITE, a_result(503))
        assert sink.outcomes == [RateOutcome.SUCCESS, RateOutcome.SERVER_ERROR]

    def test_it_registers_a_deadline_when_one_was_asked_for(self) -> None:
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process(SITE, a_result(429, retry_after="45", at=START))
        assert sink.deadlines == [(SITE, START + timedelta(seconds=45))]

    def test_it_registers_no_deadline_without_a_header(self) -> None:
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process(SITE, a_result(429))
        assert sink.deadlines == []

    def test_both_halves_happen_for_one_header(self) -> None:
        """Honouring only one would be worse than honouring neither well."""
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process(SITE, a_result(429, retry_after="30"))
        assert len(sink.observations) == 1
        assert len(sink.deadlines) == 1

    def test_a_failure_is_delivered_too(self) -> None:
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process_failure(SITE, FetchTimeoutError("slow"))
        assert sink.outcomes == [RateOutcome.TIMEOUT]

    def test_a_failure_carries_no_deadline(self) -> None:
        sink = RecordingSink()
        processor = RateFeedbackProcessor(sink, clock=FakeClock())
        processor.process_failure(SITE, NetworkError("refused"))
        assert sink.deadlines == []

    def test_it_returns_what_it_reported(self) -> None:
        """So a caller counting outcomes need not classify them twice."""
        processor = RateFeedbackProcessor(RecordingSink(), clock=FakeClock())
        assert processor.process(SITE, a_result(429)).outcome is RateOutcome.THROTTLED

    def test_a_failure_without_a_timestamp_uses_the_injected_clock(self) -> None:
        clock = FakeClock()
        clock.advance(120)
        processor = RateFeedbackProcessor(RecordingSink(), clock=clock)
        assert processor.classify_failure(NetworkError("refused")).observed_at == START + timedelta(
            seconds=120
        )

    def test_the_fetcher_is_untouched_by_any_of_this(self) -> None:
        """Classification reads what the fetcher already returns."""
        from crawler.infrastructure.http import fetcher as fetcher_module

        tokens = code_tokens(inspect.getsource(fetcher_module))
        for forbidden in ("RateFeedback", "RateOutcome", "RateController", "record_feedback"):
            assert forbidden not in tokens


class TestThePolicyAdapter:
    """The port surface, and nothing more."""

    def test_it_satisfies_the_port(self) -> None:
        policy: RatePolicy = AdaptiveRatePolicy.from_config(a_config())
        assert policy.current_rate(SITE) == 1.0

    def test_it_delegates_to_the_controller(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5)
        policy = AdaptiveRatePolicy(controller)
        policy.update_rate(SITE, feedback(RateOutcome.THROTTLED))
        assert policy.current_rate(SITE) == pytest.approx(0.5)
        assert controller.current_rate(SITE) == pytest.approx(0.5)

    def test_it_holds_no_arithmetic_of_its_own(self) -> None:
        """It exists to satisfy a port, not to decide anything."""
        tokens = code_tokens(inspect.getsource(AdaptiveRatePolicy))
        for forbidden in ("increase_step", "decrease_multiplier", "min", "max"):
            assert forbidden not in tokens

    def test_the_policy_and_a_status_surface_share_one_controller(self) -> None:
        """Two controllers would be two sets of rates, one of them unenforced."""
        controller = a_controller()
        assert AdaptiveRatePolicy(controller).controller is controller

    def test_it_exposes_the_learned_state(self) -> None:
        policy = AdaptiveRatePolicy.from_config(a_config())
        policy.update_rate(SITE, feedback())
        assert policy.state_for(SITE) is not None
        assert isinstance(policy.snapshot(), RateSnapshot)


class TestTheSchedulerIsUnaware:
    """Adaptation changed nothing the scheduler can see."""

    def test_the_scheduler_names_no_rate_machinery(self) -> None:
        from crawler.application.services import scheduler_service

        tokens = code_tokens(inspect.getsource(scheduler_service))
        for forbidden in (
            "RatePolicy",
            "AdaptiveRatePolicy",
            "RateController",
            "RateFeedback",
            "RateOutcome",
            "current_rate",
            "update_rate",
        ):
            assert forbidden not in tokens

    def test_the_frontier_names_no_rate_machinery(self) -> None:
        from crawler.infrastructure.scheduling import local_frontier

        tokens = code_tokens(inspect.getsource(local_frontier))
        for forbidden in ("RatePolicy", "RateController", "RateFeedback", "current_rate"):
            assert forbidden not in tokens

    def test_the_politeness_controller_names_no_adaptive_type(self) -> None:
        """It talks to the port, and only the port."""
        from crawler.infrastructure.scheduling import politeness

        tokens = code_tokens(inspect.getsource(politeness))
        for forbidden in ("AdaptiveRatePolicy", "RateController", "RateFeedbackProcessor"):
            assert forbidden not in tokens

    def test_a_rate_change_reaches_the_bucket_through_the_existing_seam(self) -> None:
        """The seam milestone 7 left, used for the first time and unchanged."""
        controller = a_controller(rate=2.0, multiplier=0.5, minimum=0.1)
        gate = PolitenessController(
            a_config(rate=2.0), clock=FakeClock(), rate_policy=AdaptiveRatePolicy(controller)
        )
        assert gate.current_state(SITE).requests_per_second == 2.0
        gate.record_feedback(SITE, feedback(RateOutcome.THROTTLED))
        assert gate.current_state(SITE).requests_per_second == pytest.approx(1.0)

    def test_the_gate_satisfies_the_feedback_sink_port(self) -> None:
        sink: RateFeedbackSink = PolitenessController(a_config(), clock=FakeClock())
        sink.record_feedback(SITE, feedback())
        sink.register_retry_after(SITE, START + timedelta(seconds=30))

    def test_the_whole_loop_works_end_to_end(self) -> None:
        """Processor to gate to policy to bucket, with nothing else changed."""
        controller = a_controller(rate=2.0, multiplier=0.5, minimum=0.1)
        gate = PolitenessController(
            a_config(rate=2.0), clock=FakeClock(), rate_policy=AdaptiveRatePolicy(controller)
        )
        processor = RateFeedbackProcessor(gate, clock=FakeClock())
        processor.process(SITE, a_result(429, retry_after="60", at=START))

        view = gate.current_state(SITE)
        assert view.requests_per_second == pytest.approx(1.0)
        assert view.is_retry_after_active
        assert view.blocked


class TestNoPrediction:
    """No models, no smoothing, no guessing."""

    def test_nothing_learns_beyond_the_current_rate(self) -> None:
        tokens = code_tokens(inspect.getsource(RateController))
        for forbidden in (
            "predict",
            "forecast",
            "model",
            "train",
            "average",
            "mean",
            "median",
            "history",
            "window",
            "regression",
        ):
            assert forbidden not in tokens

    def test_the_next_rate_is_a_function_of_the_current_one(self) -> None:
        """Two controllers at the same rate answer identically, whatever their past."""
        travelled = a_controller(rate=1.0, successes=1, step=0.5, multiplier=0.5, minimum=0.01)
        for _ in range(6):
            travelled.record(SITE, feedback())
        for _ in range(3):
            travelled.record(SITE, feedback(RateOutcome.THROTTLED))

        fresh = a_controller(
            rate=travelled.current_rate(SITE),
            successes=1,
            step=0.5,
            multiplier=0.5,
            minimum=0.01,
        )
        assert travelled.record(SITE, feedback()) == pytest.approx(fresh.record(OTHER, feedback()))


class TestConfiguration:
    """The four dials, plus the two that make them stable."""

    def test_defaults_load(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load().rate_limiter
        assert config.adaptive
        assert config.minimum_requests_per_second == 0.1
        assert config.maximum_requests_per_second == 5.0
        assert config.increase_step == 0.1
        assert config.decrease_multiplier == 0.5

    def test_every_dial_is_read_from_the_environment(self) -> None:
        config = (
            ConfigLoader(
                MappingConfigSource(
                    {
                        "CRAWLER_RATE_ADAPTIVE": "false",
                        "CRAWLER_RATE_MIN_RPS": "0.25",
                        "CRAWLER_RATE_MAX_RPS": "8.0",
                        "CRAWLER_RATE_INCREASE_STEP": "0.4",
                        "CRAWLER_RATE_DECREASE_MULTIPLIER": "0.25",
                        "CRAWLER_RATE_SUCCESSES_BEFORE_INCREASE": "9",
                        "CRAWLER_RATE_LATENCY_THRESHOLD_SECONDS": "3.5",
                    }
                )
            )
            .load()
            .rate_limiter
        )
        assert not config.adaptive
        assert config.minimum_requests_per_second == 0.25
        assert config.maximum_requests_per_second == 8.0
        assert config.increase_step == 0.4
        assert config.decrease_multiplier == 0.25
        assert config.successes_before_increase == 9
        assert config.latency_threshold_seconds == 3.5

    def test_a_multiplier_of_one_is_rejected(self) -> None:
        """It would not decrease, which is the one thing it must do."""
        with pytest.raises(ConfigurationError, match="decrease_multiplier"):
            RateLimiterConfig(
                default_requests_per_second=1.0,
                burst_capacity=5,
                dispatch_lookahead=8,
                decrease_multiplier=1.0,
            )

    def test_a_multiplier_above_one_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="decrease_multiplier"):
            RateLimiterConfig(
                default_requests_per_second=1.0,
                burst_capacity=5,
                dispatch_lookahead=8,
                decrease_multiplier=1.5,
            )

    def test_an_inverted_range_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="maximum_requests_per_second"):
            RateLimiterConfig(
                default_requests_per_second=1.0,
                burst_capacity=5,
                dispatch_lookahead=8,
                minimum_requests_per_second=2.0,
                maximum_requests_per_second=1.0,
            )

    def test_a_zero_floor_is_rejected(self) -> None:
        """A floor of zero is a domain that can be throttled out of existence."""
        with pytest.raises(ConfigurationError, match="minimum_requests_per_second"):
            RateLimiterConfig(
                default_requests_per_second=1.0,
                burst_capacity=5,
                dispatch_lookahead=8,
                minimum_requests_per_second=0.0,
            )

    def test_a_non_positive_step_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="increase_step"):
            RateLimiterConfig(
                default_requests_per_second=1.0,
                burst_capacity=5,
                dispatch_lookahead=8,
                increase_step=0.0,
            )

    def test_a_starting_rate_outside_the_range_is_rejected(self) -> None:
        """Clamping silently would make the stated default not the default."""
        with pytest.raises(RateLimiterError, match="outside the adaptive range"):
            RateController(
                RateLimiterConfig(
                    default_requests_per_second=9.0,
                    burst_capacity=5,
                    dispatch_lookahead=8,
                    minimum_requests_per_second=0.1,
                    maximum_requests_per_second=5.0,
                ),
                clock=FakeClock(),
            )

    def test_turning_adaptation_off_keeps_the_constant_policy(self) -> None:
        from crawler.bootstrap import build_composition_root

        root = build_composition_root(MappingConfigSource({"CRAWLER_RATE_ADAPTIVE": "false"}))
        assert isinstance(root.rate_policy, ConstantRatePolicy)
        assert root.adaptive_rate_policy is None

    def test_adaptation_is_on_by_default(self) -> None:
        from crawler.bootstrap import build_composition_root

        root = build_composition_root(MappingConfigSource({}))
        assert isinstance(root.rate_policy, AdaptiveRatePolicy)
        assert root.adaptive_rate_policy is not None

    def test_the_processor_is_wired_to_the_politeness_gate(self) -> None:
        from datetime import UTC, datetime

        from crawler.bootstrap import build_composition_root

        root = build_composition_root(MappingConfigSource({}))
        # Stamped from the real clock, because the composition root wires the
        # system one. A result fixed at the suite's synthetic START would put
        # the deadline in the past whenever the suite happened to run after
        # it, and the gate correctly records an expired deadline as none —
        # so the test would pass or fail by time of day.
        root.rate_feedback_processor.process(
            SITE, a_result(429, retry_after="30", at=datetime.now(UTC))
        )
        assert root.politeness.current_state(SITE).is_retry_after_active
        assert root.politeness.current_state(SITE).requests_per_second < 1.0


class TestObservability:
    """Every adjustment explains itself."""

    def test_an_increase_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        controller = a_controller(successes=2, step=0.1)
        with caplog.at_level(logging.INFO):
            caplog.clear()
            controller.record(SITE, feedback())
            controller.record(SITE, feedback())
        record = next(r for r in caplog.records if r.message == "rate increased")
        assert record.levelno == logging.INFO
        assert record.event == RateIncreased.__name__  # type: ignore[attr-defined]
        assert record.domain == SITE.value  # type: ignore[attr-defined]
        assert record.previous_rate == 1.0  # type: ignore[attr-defined]
        assert record.requests_per_second == pytest.approx(1.1)  # type: ignore[attr-defined]

    def test_a_decrease_is_logged_at_warning(self, caplog: pytest.LogCaptureFixture) -> None:
        """A site is unhappy; that is worth an operator's attention."""
        controller = a_controller(rate=1.0, multiplier=0.5)
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            controller.record(SITE, feedback(RateOutcome.THROTTLED))
        record = next(r for r in caplog.records if r.message == "rate decreased")
        assert record.levelno == logging.WARNING
        assert record.event == RateDecreased.__name__  # type: ignore[attr-defined]
        assert record.outcome == RateOutcome.THROTTLED.value  # type: ignore[attr-defined]
        assert record.consecutive_failures == 1  # type: ignore[attr-defined]

    def test_the_floor_is_flagged_in_the_record(self, caplog: pytest.LogCaptureFixture) -> None:
        controller = a_controller(rate=0.1, minimum=0.1)
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            controller.record(SITE, feedback(RateOutcome.SERVER_ERROR))
        record = next(r for r in caplog.records if r.message == "rate decreased")
        assert record.at_minimum  # type: ignore[attr-defined]

    def test_the_ceiling_is_flagged_in_the_record(self, caplog: pytest.LogCaptureFixture) -> None:
        controller = a_controller(rate=1.9, maximum=2.0, step=0.1, successes=1)
        with caplog.at_level(logging.INFO):
            caplog.clear()
            controller.record(SITE, feedback())
        record = next(r for r in caplog.records if r.message == "rate increased")
        assert record.at_maximum  # type: ignore[attr-defined]

    def test_retry_after_is_logged_separately(self, caplog: pytest.LogCaptureFixture) -> None:
        """Two facts at two layers, so both appear."""
        controller = a_controller(rate=1.0)
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            controller.record(SITE, feedback(RateOutcome.THROTTLED, retry_after=90.0))
        messages = [record.message for record in caplog.records]
        assert "rate decreased" in messages
        assert "retry-after applied" in messages

        record = next(r for r in caplog.records if r.message == "retry-after applied")
        assert record.event == RetryAfterApplied.__name__  # type: ignore[attr-defined]
        assert record.retry_after_seconds == 90.0  # type: ignore[attr-defined]

    def test_an_adjustment_reports_how_long_the_old_rate_held(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The figure that reveals oscillation."""
        clock = FakeClock()
        controller = a_controller(clock, successes=1, step=0.1, maximum=9.0)
        controller.record(SITE, feedback())
        clock.advance(30)
        with caplog.at_level(logging.INFO):
            caplog.clear()
            controller.record(SITE, feedback())
        record = next(r for r in caplog.records if r.message == "rate increased")
        assert record.held_previous_rate_seconds == 30.0  # type: ignore[attr-defined]

    def test_a_steady_domain_logs_nothing_at_info(self, caplog: pytest.LogCaptureFixture) -> None:
        """A converged crawl must not narrate every request."""
        controller = a_controller(rate=1.0, maximum=1.0, successes=1)
        with caplog.at_level(logging.INFO):
            caplog.clear()
            for _ in range(50):
                controller.record(SITE, feedback())
        assert not [r for r in caplog.records if r.levelno >= logging.INFO]


class TestFeedbackModel:
    """The evidence behind a classification travels with it."""

    def test_congestion_is_named_consistently(self) -> None:
        assert feedback(RateOutcome.THROTTLED).is_congestion
        assert feedback(RateOutcome.SERVER_ERROR).is_congestion
        assert feedback(RateOutcome.TIMEOUT).is_congestion

    def test_a_client_error_is_not_congestion(self) -> None:
        assert not feedback(RateOutcome.CLIENT_ERROR).is_congestion

    def test_a_success_is_not_congestion(self) -> None:
        assert not feedback(RateOutcome.SUCCESS).is_congestion

    def test_the_evidence_fields_are_optional(self) -> None:
        """A transport with no notion of HTTP still produces valid feedback."""
        bare = RateFeedback(outcome=RateOutcome.SUCCESS, observed_at=START)
        assert bare.latency_seconds is None
        assert bare.status_code is None
        assert not bare.has_retry_after

    def test_a_bare_observation_still_drives_the_controller(self) -> None:
        controller = a_controller(rate=1.0, multiplier=0.5)
        controller.record(SITE, RateFeedback(outcome=RateOutcome.TIMEOUT, observed_at=START))
        assert controller.current_rate(SITE) == pytest.approx(0.5)
