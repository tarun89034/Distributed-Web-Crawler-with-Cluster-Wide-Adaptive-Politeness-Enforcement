"""Tests for the token bucket.

Time is injected throughout: every assertion advances a fake clock by an
exact amount and checks an exact balance, so nothing here sleeps and nothing
is timing-dependent.
"""

from datetime import UTC, datetime, timedelta

import pytest

from crawler.core.exceptions import CrawlerError, RateLimiterError
from crawler.infrastructure.scheduling import TokenBucket

START = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """A clock that moves only when a test says so."""

    def __init__(self, start: datetime = START) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def a_bucket(
    *,
    capacity: float = 5.0,
    refill_rate: float = 1.0,
    initial_tokens: float | None = None,
    clock: FakeClock | None = None,
) -> tuple[TokenBucket, FakeClock]:
    the_clock = clock if clock is not None else FakeClock()
    bucket = TokenBucket(
        capacity=capacity,
        refill_rate=refill_rate,
        clock=the_clock,
        initial_tokens=initial_tokens,
    )
    return bucket, the_clock


class TestConstruction:
    def test_starts_full_by_default(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert bucket.available_tokens == 5.0

    def test_initial_balance_can_be_set(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, initial_tokens=0.0)
        assert bucket.available_tokens == 0.0

    def test_exposes_its_settings(self) -> None:
        bucket, _ = a_bucket(capacity=8.0, refill_rate=2.5)
        assert bucket.capacity == 8.0
        assert bucket.refill_rate == 2.5

    @pytest.mark.parametrize(("capacity", "rate"), [(0, 1.0), (-1, 1.0), (5, 0), (5, -2)])
    def test_rejects_non_positive_settings(self, capacity: float, rate: float) -> None:
        with pytest.raises(RateLimiterError):
            TokenBucket(capacity=capacity, refill_rate=rate, clock=FakeClock())

    @pytest.mark.parametrize("initial", [-0.1, 5.1])
    def test_rejects_out_of_range_initial_balance(self, initial: float) -> None:
        with pytest.raises(RateLimiterError, match="initial_tokens"):
            TokenBucket(capacity=5.0, refill_rate=1.0, clock=FakeClock(), initial_tokens=initial)

    def test_errors_are_in_the_crawler_hierarchy(self) -> None:
        with pytest.raises(CrawlerError):
            TokenBucket(capacity=0, refill_rate=1.0, clock=FakeClock())

    def test_repr_reports_state(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert "capacity=5.0" in repr(bucket)


class TestConsume:
    def test_consume_spends_a_token(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert bucket.consume() is True
        assert bucket.available_tokens == 4.0

    def test_consume_can_spend_several(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert bucket.consume(3.0) is True
        assert bucket.available_tokens == 2.0

    def test_consume_fails_when_short_and_spends_nothing(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, initial_tokens=0.5)
        assert bucket.consume() is False
        assert bucket.available_tokens == 0.5

    def test_consume_can_empty_the_bucket_exactly(self) -> None:
        bucket, _ = a_bucket(capacity=3.0)
        assert bucket.consume(3.0) is True
        assert bucket.available_tokens == 0.0
        assert bucket.consume() is False

    @pytest.mark.parametrize("tokens", [0, -1])
    def test_rejects_non_positive_consumption(self, tokens: float) -> None:
        bucket, _ = a_bucket()
        with pytest.raises(RateLimiterError):
            bucket.consume(tokens)

    def test_peek_does_not_spend(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert bucket.peek() == 5.0
        assert bucket.peek() == 5.0
        assert bucket.available_tokens == 5.0


class TestRefill:
    def test_tokens_accrue_at_the_refill_rate(self) -> None:
        bucket, clock = a_bucket(capacity=10.0, refill_rate=2.0, initial_tokens=0.0)
        clock.advance(3.0)
        assert bucket.available_tokens == 6.0

    def test_refill_is_fractional(self) -> None:
        bucket, clock = a_bucket(capacity=10.0, refill_rate=1.0, initial_tokens=0.0)
        clock.advance(0.25)
        assert bucket.available_tokens == 0.25

    def test_refill_is_capped_at_capacity(self) -> None:
        bucket, clock = a_bucket(capacity=5.0, refill_rate=1.0, initial_tokens=0.0)
        clock.advance(1_000.0)
        assert bucket.available_tokens == 5.0

    def test_refill_without_elapsed_time_changes_nothing(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, initial_tokens=2.0)
        for _ in range(10):
            bucket.refill()
        assert bucket.available_tokens == 2.0

    def test_clock_moving_backwards_does_not_destroy_tokens(self) -> None:
        # An NTP correction must not debit the bucket.
        bucket, clock = a_bucket(capacity=5.0, initial_tokens=3.0)
        clock.advance(-10.0)
        assert bucket.available_tokens == 3.0

    def test_refill_accumulates_across_calls(self) -> None:
        bucket, clock = a_bucket(capacity=10.0, refill_rate=1.0, initial_tokens=0.0)
        for _ in range(4):
            clock.advance(0.5)
            bucket.refill()
        assert bucket.available_tokens == 2.0


class TestBurstBehaviour:
    def test_a_full_bucket_permits_a_burst(self) -> None:
        # The point of a token bucket over a fixed delay: arrive, do a few
        # requests quickly, then settle to the steady rate.
        bucket, _ = a_bucket(capacity=5.0, refill_rate=1.0)
        assert sum(1 for _ in range(5) if bucket.consume()) == 5
        assert bucket.consume() is False

    def test_burst_recharges_over_time(self) -> None:
        bucket, clock = a_bucket(capacity=5.0, refill_rate=1.0, initial_tokens=0.0)
        clock.advance(5.0)
        assert sum(1 for _ in range(5) if bucket.consume()) == 5

    def test_long_run_rate_is_the_refill_rate(self) -> None:
        # Drain the burst, then check throughput matches the rate exactly.
        bucket, clock = a_bucket(capacity=5.0, refill_rate=2.0, initial_tokens=0.0)
        dispatched = 0
        for _ in range(100):
            clock.advance(0.1)
            if bucket.consume():
                dispatched += 1
        assert dispatched == 20  # 10 seconds at 2/s

    def test_capacity_bounds_the_burst_after_idling(self) -> None:
        bucket, clock = a_bucket(capacity=3.0, refill_rate=1.0, initial_tokens=0.0)
        clock.advance(3_600.0)
        assert sum(1 for _ in range(10) if bucket.consume()) == 3


class TestTimeUntilNextToken:
    def test_zero_when_a_token_is_available(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        assert bucket.time_until_next_token() == 0.0

    def test_reports_the_exact_wait(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, refill_rate=2.0, initial_tokens=0.0)
        assert bucket.time_until_next_token() == 0.5

    def test_shrinks_as_time_passes(self) -> None:
        bucket, clock = a_bucket(capacity=5.0, refill_rate=1.0, initial_tokens=0.0)
        assert bucket.time_until_next_token() == 1.0
        clock.advance(0.75)
        assert bucket.time_until_next_token() == pytest.approx(0.25)

    @pytest.mark.parametrize("rate", [0.3, 1.0, 3.0, 7.0, 60.0, 999.0])
    def test_waiting_exactly_that_long_always_suffices(self, rate: float) -> None:
        # The property that removes any need for polling: a caller that
        # waits the reported duration must never wake up still short. Rates
        # whose reciprocal is not representable in microseconds (1/3, 1/7)
        # are the cases that would otherwise spin.
        bucket, clock = a_bucket(capacity=5.0, refill_rate=rate, initial_tokens=0.0)
        clock.advance(bucket.time_until_next_token())
        assert bucket.consume() is True

    def test_the_wait_is_rounded_up_to_microseconds(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, refill_rate=3.0, initial_tokens=0.0)
        # 1/3 s is 0.333333... — rounded up rather than truncated.
        assert bucket.time_until_next_token() == 0.333334

    def test_can_ask_about_several_tokens(self) -> None:
        bucket, _ = a_bucket(capacity=5.0, refill_rate=1.0, initial_tokens=0.0)
        assert bucket.time_until_next_token(3.0) == 3.0

    def test_rejects_a_wait_that_exceeds_capacity(self) -> None:
        bucket, _ = a_bucket(capacity=5.0)
        with pytest.raises(RateLimiterError, match="capacity"):
            bucket.time_until_next_token(6.0)

    @pytest.mark.parametrize("tokens", [0, -1])
    def test_rejects_non_positive_amounts(self, tokens: float) -> None:
        bucket, _ = a_bucket()
        with pytest.raises(RateLimiterError):
            bucket.time_until_next_token(tokens)


class TestRetuning:
    def test_rate_change_keeps_the_balance(self) -> None:
        bucket, _ = a_bucket(capacity=10.0, refill_rate=1.0, initial_tokens=4.0)
        bucket.set_refill_rate(5.0)
        assert bucket.available_tokens == 4.0
        assert bucket.refill_rate == 5.0

    def test_elapsed_time_is_credited_at_the_old_rate(self) -> None:
        # Retuning must not retroactively reprice time already served.
        bucket, clock = a_bucket(capacity=10.0, refill_rate=1.0, initial_tokens=0.0)
        clock.advance(2.0)
        bucket.set_refill_rate(10.0)
        assert bucket.available_tokens == 2.0

    def test_new_rate_applies_afterwards(self) -> None:
        bucket, clock = a_bucket(capacity=100.0, refill_rate=1.0, initial_tokens=0.0)
        bucket.set_refill_rate(10.0)
        clock.advance(2.0)
        assert bucket.available_tokens == 20.0

    def test_rejects_a_non_positive_rate(self) -> None:
        bucket, _ = a_bucket()
        with pytest.raises(RateLimiterError):
            bucket.set_refill_rate(0)


class TestIsolation:
    def test_buckets_do_not_share_state(self) -> None:
        clock = FakeClock()
        first, _ = a_bucket(capacity=5.0, clock=clock)
        second, _ = a_bucket(capacity=5.0, clock=clock)
        first.consume(5.0)
        assert first.available_tokens == 0.0
        assert second.available_tokens == 5.0
