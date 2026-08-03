"""Tests for retry policy and error translation.

These are unit tests: the failure modes under test (connection resets, auth
rejections) are far easier to provoke by raising the client's own exception
types than by breaking a live server.
"""

import random

import pytest
from redis import exceptions as redis_exceptions

from crawler.core.exceptions import ConfigurationError, CrawlerError, PersistenceError
from crawler.infrastructure.persistence import RetryPolicy, is_transient, run_with_retry


class RecordingSleeper:
    """Captures requested delays instead of waiting for them."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def a_policy(**overrides: object) -> RetryPolicy:
    fields: dict[str, object] = {
        "max_attempts": 3,
        "base_delay_seconds": 0.1,
        "max_delay_seconds": 1.0,
        "jitter": False,
    }
    fields.update(overrides)
    return RetryPolicy(**fields)  # type: ignore[arg-type]


class TestTransientClassification:
    @pytest.mark.parametrize(
        "error",
        [
            redis_exceptions.ConnectionError("reset"),
            redis_exceptions.TimeoutError("slow"),
            redis_exceptions.BusyLoadingError("loading"),
        ],
    )
    def test_recoverable_failures_are_transient(self, error: Exception) -> None:
        assert is_transient(error)

    @pytest.mark.parametrize(
        "error",
        [
            redis_exceptions.AuthenticationError("bad password"),
            redis_exceptions.ResponseError("WRONGTYPE"),
            redis_exceptions.DataError("bad value"),
        ],
    )
    def test_permanent_failures_are_not_transient(self, error: Exception) -> None:
        assert not is_transient(error)

    def test_auth_failure_is_permanent_despite_subclassing_connection_error(self) -> None:
        # AuthenticationError subclasses ConnectionError; retrying a wrong
        # password just delays the inevitable.
        error = redis_exceptions.AuthenticationError("nope")
        assert isinstance(error, redis_exceptions.ConnectionError)
        assert not is_transient(error)


class TestBackoffSchedule:
    def test_delay_doubles_per_attempt(self) -> None:
        policy = a_policy(base_delay_seconds=0.1, max_delay_seconds=10.0)
        assert [policy.delay_for(n) for n in (1, 2, 3, 4)] == [0.1, 0.2, 0.4, 0.8]

    def test_delay_is_capped(self) -> None:
        policy = a_policy(base_delay_seconds=1.0, max_delay_seconds=3.0)
        assert [policy.delay_for(n) for n in (1, 2, 3, 9)] == [1.0, 2.0, 3.0, 3.0]

    def test_attempt_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="attempt"):
            a_policy().delay_for(0)

    @pytest.mark.parametrize(
        ("field", "value"),
        [("max_attempts", 0), ("base_delay_seconds", 0.0), ("max_delay_seconds", 0.001)],
    )
    def test_incoherent_policies_are_rejected(self, field: str, value: float) -> None:
        with pytest.raises(ConfigurationError):
            a_policy(**{field: value})


class TestRetryExecution:
    async def test_success_on_first_attempt_does_not_sleep(self) -> None:
        sleeper = RecordingSleeper()
        calls = 0

        async def call() -> str:
            nonlocal calls
            calls += 1
            return "ok"

        result = await run_with_retry("GET k", call, a_policy(), sleep=sleeper)
        assert result == "ok"
        assert calls == 1
        assert sleeper.delays == []

    async def test_transient_failure_is_retried_until_success(self) -> None:
        sleeper = RecordingSleeper()
        attempts = 0

        async def call() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise redis_exceptions.ConnectionError("reset")
            return "ok"

        result = await run_with_retry("GET k", call, a_policy(), sleep=sleeper)
        assert result == "ok"
        assert attempts == 3
        assert sleeper.delays == [0.1, 0.2]

    async def test_attempts_are_bounded(self) -> None:
        sleeper = RecordingSleeper()
        attempts = 0

        async def call() -> str:
            nonlocal attempts
            attempts += 1
            raise redis_exceptions.ConnectionError("reset")

        with pytest.raises(PersistenceError, match="after 3 attempts"):
            await run_with_retry("GET k", call, a_policy(), sleep=sleeper)
        assert attempts == 3
        assert sleeper.delays == [0.1, 0.2]  # No sleep after the final failure.

    async def test_permanent_failure_is_not_retried(self) -> None:
        sleeper = RecordingSleeper()
        attempts = 0

        async def call() -> str:
            nonlocal attempts
            attempts += 1
            raise redis_exceptions.ResponseError("WRONGTYPE")

        with pytest.raises(PersistenceError, match="WRONGTYPE"):
            await run_with_retry("GET k", call, a_policy(), sleep=sleeper)
        assert attempts == 1
        assert sleeper.delays == []

    async def test_single_attempt_policy_disables_retrying(self) -> None:
        sleeper = RecordingSleeper()
        attempts = 0

        async def call() -> str:
            nonlocal attempts
            attempts += 1
            raise redis_exceptions.ConnectionError("reset")

        with pytest.raises(PersistenceError):
            await run_with_retry("GET k", call, a_policy(max_attempts=1), sleep=sleeper)
        assert attempts == 1
        assert sleeper.delays == []

    async def test_jitter_keeps_delays_within_the_schedule(self) -> None:
        sleeper = RecordingSleeper()
        policy = a_policy(jitter=True, max_attempts=4)

        async def call() -> str:
            raise redis_exceptions.ConnectionError("reset")

        with pytest.raises(PersistenceError):
            await run_with_retry("GET k", call, policy, sleep=sleeper, rng=random.Random(1234))
        # Full jitter draws from [0, scheduled]; never longer than scheduled.
        assert len(sleeper.delays) == 3
        for index, delay in enumerate(sleeper.delays, start=1):
            assert 0.0 <= delay <= policy.delay_for(index)

    async def test_jitter_is_reproducible_for_a_seeded_source(self) -> None:
        async def failing() -> str:
            raise redis_exceptions.ConnectionError("reset")

        async def delays_for(seed: int) -> list[float]:
            sleeper = RecordingSleeper()
            with pytest.raises(PersistenceError):
                await run_with_retry(
                    "GET k",
                    failing,
                    a_policy(jitter=True),
                    sleep=sleeper,
                    rng=random.Random(seed),
                )
            return sleeper.delays

        assert await delays_for(7) == await delays_for(7)


class TestErrorLeakage:
    async def test_redis_exceptions_never_escape(self) -> None:
        async def call() -> str:
            raise redis_exceptions.ConnectionError("reset")

        with pytest.raises(PersistenceError) as caught:
            await run_with_retry("GET k", call, a_policy(max_attempts=1))
        # A crawler-level error, with the client exception kept as the cause
        # so the original stack is still available for debugging.
        assert isinstance(caught.value, CrawlerError)
        assert not isinstance(caught.value, redis_exceptions.RedisError)
        assert isinstance(caught.value.__cause__, redis_exceptions.ConnectionError)

    async def test_error_message_names_the_operation(self) -> None:
        async def call() -> str:
            raise redis_exceptions.ResponseError("WRONGTYPE")

        with pytest.raises(PersistenceError, match="SMEMBERS ring:nodes"):
            await run_with_retry("SMEMBERS ring:nodes", call, a_policy())
