"""Tests for the rate policy abstraction.

Two concerns: the constant policy is deterministic, and routing the
politeness controller's rate lookups through a policy changed nothing.
"""

import dataclasses
from datetime import UTC, datetime, timedelta

import pytest

from crawler.core.config import RateLimiterConfig
from crawler.core.domain import RateOutcome
from crawler.core.exceptions import RateLimiterError
from crawler.core.interfaces import RatePolicy
from crawler.core.models import RateFeedback
from crawler.core.value_objects import DomainName
from crawler.infrastructure.scheduling import ConstantRatePolicy, PolitenessController

START = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """A clock that moves only when a test says so."""

    def __init__(self, start: datetime = START) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class RecordingRatePolicy:
    """A policy that reports a fixed rate and remembers what it was told."""

    def __init__(self, rate: float) -> None:
        self.rate = rate
        self.observations: list[tuple[DomainName, RateOutcome]] = []

    def current_rate(self, domain: DomainName) -> float:
        return self.rate

    def update_rate(self, domain: DomainName, feedback: RateFeedback) -> None:
        self.observations.append((domain, feedback.outcome))


def a_config(*, rate: float = 1.0, burst: int = 5) -> RateLimiterConfig:
    return RateLimiterConfig(
        default_requests_per_second=rate,
        burst_capacity=burst,
        dispatch_lookahead=8,
    )


def some_feedback(outcome: RateOutcome = RateOutcome.SUCCESS) -> RateFeedback:
    return RateFeedback(outcome=outcome, observed_at=START)


class TestPortConformance:
    def test_constant_policy_satisfies_the_port(self) -> None:
        policy: RatePolicy = ConstantRatePolicy(2.0)
        assert policy.current_rate(DomainName("example.com")) == 2.0

    def test_a_test_double_satisfies_the_port(self) -> None:
        # Structural typing: the double never imports the protocol.
        policy: RatePolicy = RecordingRatePolicy(3.0)
        policy.update_rate(DomainName("example.com"), some_feedback())
        assert policy.current_rate(DomainName("example.com")) == 3.0


class TestConstantRatePolicy:
    def test_returns_the_configured_rate(self) -> None:
        assert ConstantRatePolicy(2.5).current_rate(DomainName("example.com")) == 2.5

    def test_the_same_rate_for_every_domain(self) -> None:
        policy = ConstantRatePolicy(1.5)
        rates = {policy.current_rate(DomainName(f"d{index:03d}.example")) for index in range(100)}
        assert rates == {1.5}

    def test_repeated_reads_are_identical(self) -> None:
        policy = ConstantRatePolicy(0.25)
        domain = DomainName("example.com")
        assert {policy.current_rate(domain) for _ in range(50)} == {0.25}

    def test_an_unseen_domain_is_answered(self) -> None:
        # Policies must answer for any domain, including a brand-new one.
        assert ConstantRatePolicy(4.0).current_rate(DomainName("never.seen.example")) == 4.0

    def test_from_config_uses_the_configured_rps(self) -> None:
        policy = ConstantRatePolicy.from_config(a_config(rate=3.75))
        assert policy.requests_per_second == 3.75
        assert policy.current_rate(DomainName("example.com")) == 3.75

    @pytest.mark.parametrize("outcome", list(RateOutcome))
    def test_feedback_never_changes_the_rate(self, outcome: RateOutcome) -> None:
        # Constant by definition: that is the contract, not an omission.
        policy = ConstantRatePolicy(2.0)
        domain = DomainName("example.com")
        for _ in range(10):
            policy.update_rate(domain, some_feedback(outcome))
        assert policy.current_rate(domain) == 2.0

    def test_feedback_for_one_domain_does_not_affect_another(self) -> None:
        policy = ConstantRatePolicy(2.0)
        policy.update_rate(DomainName("a.example"), some_feedback(RateOutcome.THROTTLED))
        assert policy.current_rate(DomainName("b.example")) == 2.0

    @pytest.mark.parametrize("rate", [0, -0.5, -10])
    def test_a_non_positive_rate_is_rejected(self, rate: float) -> None:
        # A zero rate is a block, not a rate; rejecting it here beats a
        # domain that mysteriously never dispatches.
        with pytest.raises(RateLimiterError, match="requests_per_second"):
            ConstantRatePolicy(rate)

    def test_repr_reports_the_rate(self) -> None:
        assert "2.0" in repr(ConstantRatePolicy(2.0))


class TestRateFeedback:
    def test_is_immutable(self) -> None:
        feedback = some_feedback()
        with pytest.raises(dataclasses.FrozenInstanceError):
            feedback.outcome = RateOutcome.TIMEOUT  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        assert some_feedback() == some_feedback()
        assert some_feedback() != some_feedback(RateOutcome.TIMEOUT)

    def test_carries_no_domain(self) -> None:
        # The domain is passed alongside it, so duplicating it here would
        # create two fields that could disagree. Asserted as an absence
        # rather than an exact field set: adaptive control later added the
        # evidence behind an outcome — latency, status, Retry-After — and
        # pinning the whole set would have made this test object to any new
        # field rather than to the one it exists to keep out.
        fields = {field.name for field in dataclasses.fields(some_feedback())}
        assert "domain" not in fields
        assert {"outcome", "observed_at"} <= fields


class TestControllerUsesThePolicy:
    def test_the_default_policy_preserves_configured_behaviour(self) -> None:
        controller = PolitenessController(a_config(rate=2.0), clock=FakeClock())
        assert controller.current_state(DomainName("example.com")).requests_per_second == 2.0

    def test_an_injected_policy_supplies_the_rate(self) -> None:
        controller = PolitenessController(
            a_config(rate=1.0), clock=FakeClock(), rate_policy=RecordingRatePolicy(7.0)
        )
        assert controller.current_state(DomainName("example.com")).requests_per_second == 7.0

    def test_the_policy_rate_drives_the_token_bucket(self) -> None:
        clock = FakeClock()
        controller = PolitenessController(
            a_config(rate=1.0, burst=10), clock=clock, rate_policy=RecordingRatePolicy(4.0)
        )
        domain = DomainName("example.com")
        for _ in range(10):
            controller.reserve_token(domain)
        assert controller.can_dispatch(domain) is False
        clock.advance(1.0)  # 4 tokens per second, per the policy
        assert controller.current_state(domain).available_tokens == 4.0

    def test_capacity_still_comes_from_configuration(self) -> None:
        # The policy answers "how fast", not "how bursty".
        controller = PolitenessController(
            a_config(rate=1.0, burst=3), clock=FakeClock(), rate_policy=RecordingRatePolicy(9.0)
        )
        assert controller.current_state(DomainName("example.com")).capacity == 3.0

    def test_the_policy_is_exposed(self) -> None:
        policy = RecordingRatePolicy(1.0)
        controller = PolitenessController(a_config(), clock=FakeClock(), rate_policy=policy)
        assert controller.rate_policy is policy

    def test_feedback_reaches_the_policy(self) -> None:
        policy = RecordingRatePolicy(1.0)
        controller = PolitenessController(a_config(), clock=FakeClock(), rate_policy=policy)
        domain = DomainName("example.com")
        controller.record_feedback(domain, some_feedback(RateOutcome.THROTTLED))
        assert policy.observations == [(domain, RateOutcome.THROTTLED)]

    def test_feedback_under_a_constant_policy_changes_nothing(self) -> None:
        controller = PolitenessController(a_config(rate=2.0), clock=FakeClock())
        domain = DomainName("example.com")
        for outcome in RateOutcome:
            controller.record_feedback(domain, some_feedback(outcome))
        assert controller.current_state(domain).requests_per_second == 2.0

    def test_a_policy_rate_change_retunes_the_bucket(self) -> None:
        # Proves the seam works end to end, without any adaptive logic here.
        clock = FakeClock()
        policy = RecordingRatePolicy(1.0)
        controller = PolitenessController(a_config(burst=100), clock=clock, rate_policy=policy)
        domain = DomainName("example.com")
        controller.current_state(domain)

        policy.rate = 10.0
        controller.record_feedback(domain, some_feedback())

        assert controller.current_state(domain).requests_per_second == 10.0

        # Spend enough to leave headroom, or the refill would simply cap at
        # capacity and prove nothing about the rate.
        for _ in range(20):
            controller.reserve_token(domain)
        before = controller.current_state(domain).available_tokens
        assert before == 80.0
        clock.advance(1.0)
        assert controller.current_state(domain).available_tokens == before + 10.0

    def test_a_rate_change_preserves_the_existing_balance(self) -> None:
        # Retuning must not discard tokens already earned.
        clock = FakeClock()
        policy = RecordingRatePolicy(1.0)
        controller = PolitenessController(a_config(burst=10), clock=clock, rate_policy=policy)
        domain = DomainName("example.com")
        for _ in range(4):
            controller.reserve_token(domain)
        assert controller.current_state(domain).available_tokens == 6.0

        policy.rate = 50.0
        controller.record_feedback(domain, some_feedback())
        assert controller.current_state(domain).available_tokens == 6.0

    def test_manual_set_rate_still_overrides(self) -> None:
        controller = PolitenessController(a_config(rate=1.0), clock=FakeClock())
        domain = DomainName("example.com")
        controller.set_rate(domain, 5.0)
        assert controller.current_state(domain).requests_per_second == 5.0

    def test_the_snapshot_reports_the_policy_rate(self) -> None:
        controller = PolitenessController(
            a_config(rate=1.0), clock=FakeClock(), rate_policy=RecordingRatePolicy(6.0)
        )
        domain = DomainName("example.com")
        controller.current_state(domain)
        assert controller.snapshot().rates[domain] == 6.0
