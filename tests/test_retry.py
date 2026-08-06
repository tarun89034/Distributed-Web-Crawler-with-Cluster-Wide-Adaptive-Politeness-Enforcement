"""Milestone 18 — Retry of Failed Fetches.

Six groups: the policy in isolation, the models it works over, the backoff
where it is enforced, the attempt count where it is stored, the crawl end to
end, and the boundaries that must keep being true.

The policy under test is always the production class. What is substituted is
only what the crawl-loop suite already substitutes — the network and the store
— so an integration test here observes the real pipeline deciding a real
retry and the real politeness controller holding the domain back.
"""

import inspect
from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random
from typing import Any

import pytest

from crawler.core.config import DEFAULT_RETRY_STATUS_CODES, FrontierConfig, RetryConfig
from crawler.core.domain import CrawlPriority, CrawlStatus
from crawler.core.events import RetryExhausted, RetryScheduled
from crawler.core.exceptions import (
    ConfigurationError,
    FetchTimeoutError,
    FrontierFullError,
    NetworkError,
    RateLimiterError,
    ResponseTooLargeError,
    TooManyRedirectsError,
    ValidationError,
)
from crawler.core.interfaces import RetryBackoffSink, RetryPolicy
from crawler.core.models import (
    REASON_DISABLED,
    REASON_EXHAUSTED,
    REASON_PERMANENT,
    REASON_TRANSIENT,
    FetchFailure,
    QueueEntry,
    RetryDecision,
)
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.persistence import SqliteFrontierStore
from crawler.infrastructure.scheduling import (
    REASON_RETRY_BACKOFF,
    DurableFrontier,
    ExponentialBackoffRetryPolicy,
    LocalFrontier,
    PolitenessController,
)
from tests.crawl_support import (
    FakeClock,
    FakeWeb,
    Harness,
    a_rate_config,
    a_retry_config,
    a_robots_config,
)

ORIGIN = "https://example.com"
PAGE = f"{ORIGIN}/page-0"
START = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)


def a_failure(
    *,
    attempt: int = 1,
    status_code: int | None = None,
    error: NetworkError | None = None,
) -> FetchFailure:
    """Return a failure for ``PAGE``, defaulting to a timeout."""
    if status_code is None and error is None:
        error = FetchTimeoutError("timed out")
    return FetchFailure(
        url=URL(PAGE),
        domain=DomainName("example.com"),
        attempt_number=attempt,
        status_code=status_code,
        error=error,
    )


def a_policy(**overrides: object) -> ExponentialBackoffRetryPolicy:
    """Return the production policy over test settings, jitter off."""
    return ExponentialBackoffRetryPolicy(a_retry_config(**overrides))  # type: ignore[arg-type]


def an_entry(*, attempt: int = 1, url: str = PAGE) -> QueueEntry:
    """Return a queue entry for ``url``."""
    return QueueEntry(url=URL(url), depth=0, discovered_at=START, attempt=attempt)


class TestBackoffSequence:
    """What the policy computes, given nothing but a failure."""

    def test_the_delay_grows_by_the_multiplier_each_attempt(self) -> None:
        policy = a_policy(max_attempts=5, base_delay_seconds=1.0, multiplier=2.0)
        delays = [policy.decide(a_failure(attempt=n)).delay_seconds for n in (1, 2, 3, 4)]
        assert delays == [1.0, 2.0, 4.0, 8.0]

    def test_a_multiplier_of_one_is_a_constant_delay(self) -> None:
        """A legitimate choice, not a degenerate one: predictable is a shape."""
        policy = a_policy(max_attempts=5, base_delay_seconds=3.0, multiplier=1.0)
        delays = [policy.decide(a_failure(attempt=n)).delay_seconds for n in (1, 2, 3, 4)]
        assert delays == [3.0, 3.0, 3.0, 3.0]

    def test_the_delay_is_capped(self) -> None:
        policy = a_policy(
            max_attempts=10, base_delay_seconds=1.0, multiplier=10.0, max_delay_seconds=5.0
        )
        delays = [policy.decide(a_failure(attempt=n)).delay_seconds for n in (1, 2, 3)]
        assert delays == [1.0, 5.0, 5.0]

    def test_the_first_delay_is_the_base_delay(self) -> None:
        policy = a_policy(base_delay_seconds=0.25)
        assert policy.decide(a_failure(attempt=1)).delay_seconds == 0.25

    def test_a_decision_to_retry_names_the_next_attempt(self) -> None:
        decision = a_policy().decide(a_failure(attempt=2))
        assert decision.attempt_number == 2
        assert decision.next_attempt_number == 3


class TestAttemptBudget:
    """When the policy stops."""

    def test_the_last_permitted_attempt_is_not_retried(self) -> None:
        policy = a_policy(max_attempts=3)
        assert policy.decide(a_failure(attempt=2)).should_retry
        assert not policy.decide(a_failure(attempt=3)).should_retry

    def test_exhaustion_is_reported_as_such(self) -> None:
        decision = a_policy(max_attempts=2).decide(a_failure(attempt=2))
        assert decision.reason == REASON_EXHAUSTED

    def test_max_attempts_of_one_never_retries(self) -> None:
        assert not a_policy(max_attempts=1).decide(a_failure(attempt=1)).should_retry

    def test_an_attempt_beyond_the_budget_is_given_up_rather_than_refused(self) -> None:
        """A journal from a build with a larger budget must not strand a URL."""
        decision = a_policy(max_attempts=3).decide(a_failure(attempt=99))
        assert not decision.should_retry
        assert decision.reason == REASON_EXHAUSTED

    def test_a_decision_not_to_retry_names_the_attempt_that_failed(self) -> None:
        decision = a_policy(max_attempts=2).decide(a_failure(attempt=2))
        assert decision.next_attempt_number == 2


class TestRetryableFailures:
    """Which failures the policy calls transient."""

    @pytest.mark.parametrize("status", DEFAULT_RETRY_STATUS_CODES)
    def test_every_default_status_is_retried(self, status: int) -> None:
        assert a_policy().decide(a_failure(status_code=status)).should_retry

    @pytest.mark.parametrize("status", (200, 301, 400, 401, 403, 404, 405, 410))
    def test_an_answer_about_the_resource_is_not_retried(self, status: int) -> None:
        decision = a_policy().decide(a_failure(status_code=status))
        assert not decision.should_retry
        assert decision.reason == REASON_PERMANENT

    def test_a_timeout_is_retried(self) -> None:
        assert a_policy().decide(a_failure(error=FetchTimeoutError("slow"))).should_retry

    def test_a_bare_network_error_is_retried(self) -> None:
        """The fetcher's catch-all: a reset connection, a name that would not resolve."""
        assert a_policy().decide(a_failure(error=NetworkError("connection reset"))).should_retry

    def test_a_redirect_loop_is_not_retried(self) -> None:
        """The server answered every time and will answer the same way again."""
        decision = a_policy().decide(a_failure(error=TooManyRedirectsError("looping")))
        assert not decision.should_retry
        assert decision.reason == REASON_PERMANENT

    def test_an_oversized_body_is_not_retried(self) -> None:
        decision = a_policy().decide(a_failure(error=ResponseTooLargeError("too big")))
        assert not decision.should_retry

    def test_the_retryable_statuses_are_configurable(self) -> None:
        policy = a_policy(retry_status_codes=(418,))
        assert policy.decide(a_failure(status_code=418)).should_retry
        assert not policy.decide(a_failure(status_code=503)).should_retry

    def test_no_configured_statuses_still_retries_connection_failures(self) -> None:
        policy = a_policy(retry_status_codes=())
        assert not policy.decide(a_failure(status_code=503)).should_retry
        assert policy.decide(a_failure(error=FetchTimeoutError("slow"))).should_retry


class TestDisabled:
    """A policy that has been switched off."""

    def test_nothing_is_retried(self) -> None:
        decision = a_policy(enabled=False).decide(a_failure())
        assert not decision.should_retry
        assert decision.reason == REASON_DISABLED

    def test_no_status_counts_as_transient(self) -> None:
        """So a 503 reaches the parser exactly as it did before this milestone."""
        assert not a_policy(enabled=False).is_transient_status(503)

    def test_disabled_outranks_exhausted_and_permanent(self) -> None:
        """It names the thing an operator could change."""
        policy = a_policy(enabled=False, max_attempts=1)
        assert policy.decide(a_failure(attempt=9, status_code=404)).reason == REASON_DISABLED


class TestJitter:
    """Spreading the backoff, reproducibly."""

    def test_a_jittered_delay_stays_in_the_upper_half(self) -> None:
        config = a_retry_config(max_attempts=50, base_delay_seconds=4.0, jitter=True)
        policy = ExponentialBackoffRetryPolicy(config, random=Random(7))
        for _ in range(200):
            delay = policy.decide(a_failure(attempt=1)).delay_seconds
            assert 2.0 <= delay <= 4.0

    def test_jitter_never_retries_immediately(self) -> None:
        """A draw near zero would be no backoff at all against a failing host."""
        config = a_retry_config(max_attempts=50, base_delay_seconds=1.0, jitter=True)
        policy = ExponentialBackoffRetryPolicy(config, random=Random(1))
        assert all(policy.decide(a_failure(attempt=1)).delay_seconds > 0.0 for _ in range(200))

    def test_the_same_seed_gives_the_same_sequence(self) -> None:
        config = a_retry_config(max_attempts=50, jitter=True)
        first = ExponentialBackoffRetryPolicy(config, random=Random(42))
        second = ExponentialBackoffRetryPolicy(config, random=Random(42))
        assert [first.decide(a_failure()).delay_seconds for _ in range(20)] == [
            second.decide(a_failure()).delay_seconds for _ in range(20)
        ]

    def test_jitter_off_gives_the_exact_computed_delay(self) -> None:
        policy = ExponentialBackoffRetryPolicy(
            a_retry_config(base_delay_seconds=1.5, jitter=False), random=Random(3)
        )
        assert policy.decide(a_failure(attempt=1)).delay_seconds == 1.5

    def test_the_policy_holds_its_own_generator(self) -> None:
        """Seeding the process-wide `random` must not steer this crawler's backoff."""
        import random as random_module

        config = a_retry_config(max_attempts=50, jitter=True)
        policy = ExponentialBackoffRetryPolicy(config, random=Random(11))
        first = [policy.decide(a_failure()).delay_seconds for _ in range(5)]
        random_module.seed(0)
        policy_again = ExponentialBackoffRetryPolicy(config, random=Random(11))
        assert [policy_again.decide(a_failure()).delay_seconds for _ in range(5)] == first


class TestConfiguration:
    """What the schema accepts, and what it refuses."""

    def test_the_defaults(self) -> None:
        config = RetryConfig()
        assert config.enabled
        assert config.max_attempts == 3
        assert config.base_delay_seconds == 1.0
        assert config.multiplier == 2.0
        assert config.max_delay_seconds == 60.0
        assert config.jitter
        assert config.retry_status_codes == DEFAULT_RETRY_STATUS_CODES

    def test_retrying_is_on_by_default(self) -> None:
        """Unlike durability, it costs nothing while nothing is failing."""
        assert RetryConfig().enabled is True

    def test_zero_attempts_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="max_attempts"):
            RetryConfig(max_attempts=0)

    def test_a_non_positive_base_delay_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="base_delay_seconds"):
            RetryConfig(base_delay_seconds=0.0)

    def test_a_shrinking_multiplier_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="multiplier"):
            RetryConfig(multiplier=0.5)

    def test_a_ceiling_below_the_floor_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="max_delay_seconds"):
            RetryConfig(base_delay_seconds=10.0, max_delay_seconds=1.0)

    def test_an_implausible_status_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="status code"):
            RetryConfig(retry_status_codes=(99,))

    def test_duplicate_statuses_are_collapsed(self) -> None:
        assert RetryConfig(retry_status_codes=(503, 503, 500)).retry_status_codes == (503, 500)

    def test_the_loader_reads_every_setting(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        config = ConfigLoader(
            MappingConfigSource(
                {
                    "CRAWLER_RETRY_ENABLED": "false",
                    "CRAWLER_RETRY_MAX_ATTEMPTS": "7",
                    "CRAWLER_RETRY_BASE_DELAY_SECONDS": "0.5",
                    "CRAWLER_RETRY_MULTIPLIER": "3",
                    "CRAWLER_RETRY_MAX_DELAY_SECONDS": "120",
                    "CRAWLER_RETRY_JITTER": "false",
                    "CRAWLER_RETRY_STATUS_CODES": "429, 503",
                }
            )
        ).load()
        assert config.retry.enabled is False
        assert config.retry.max_attempts == 7
        assert config.retry.base_delay_seconds == 0.5
        assert config.retry.multiplier == 3.0
        assert config.retry.max_delay_seconds == 120.0
        assert config.retry.jitter is False
        assert config.retry.retry_status_codes == (429, 503)

    def test_a_malformed_status_list_is_refused(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        with pytest.raises(ConfigurationError, match="CRAWLER_RETRY_STATUS_CODES"):
            ConfigLoader(MappingConfigSource({"CRAWLER_RETRY_STATUS_CODES": "503,oops"})).load()

    def test_the_composition_root_wires_by_configuration(self) -> None:
        from crawler.bootstrap.composition import CompositionRoot
        from crawler.core.config import ConfigLoader, MappingConfigSource

        def a_root(**env: str) -> CompositionRoot:
            return CompositionRoot(ConfigLoader(MappingConfigSource(env)).load())

        assert a_root(CRAWLER_RETRY_ENABLED="false").fetch_retry_policy is None
        policy = a_root().fetch_retry_policy
        assert policy is not None
        assert policy.max_attempts == 3

    def test_the_two_retry_policies_are_kept_apart_at_the_root(self) -> None:
        """`retry_policy` is Redis command retry; `fetch_retry_policy` is this one."""
        from crawler.bootstrap.composition import CompositionRoot
        from crawler.core.config import ConfigLoader, MappingConfigSource

        root = CompositionRoot(ConfigLoader(MappingConfigSource({})).load())
        # That the two cannot be confused is a *type* fact — mypy calls an
        # isinstance check between them unreachable — so what is left to
        # assert at runtime is that both accessors exist and answer.
        assert isinstance(root.fetch_retry_policy, ExponentialBackoffRetryPolicy)
        assert root.retry_policy.max_attempts >= 1


class TestModels:
    """The two values the port works over."""

    def test_a_failure_needs_a_status_or_an_error(self) -> None:
        with pytest.raises(ValidationError, match="status code or an error"):
            FetchFailure(url=URL(PAGE), domain=DomainName("example.com"), attempt_number=1)

    def test_a_failure_rejects_a_zeroth_attempt(self) -> None:
        with pytest.raises(ValidationError, match="attempt_number"):
            a_failure(attempt=0)

    def test_a_status_failure_describes_itself_by_status(self) -> None:
        assert a_failure(status_code=503).description == "http-503"

    def test_an_error_failure_describes_itself_by_type(self) -> None:
        assert a_failure(error=FetchTimeoutError("x")).description == "FetchTimeoutError"

    def test_had_response_separates_the_two_shapes(self) -> None:
        assert a_failure(status_code=500).had_response
        assert not a_failure(error=NetworkError("x")).had_response

    def test_a_decision_not_to_retry_may_not_carry_a_delay(self) -> None:
        with pytest.raises(ValidationError, match="must not carry a delay"):
            RetryDecision(
                should_retry=False, attempt_number=1, delay_seconds=5.0, reason=REASON_EXHAUSTED
            )

    def test_a_negative_delay_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="delay_seconds"):
            RetryDecision(
                should_retry=True, attempt_number=1, delay_seconds=-1.0, reason=REASON_TRANSIENT
            )

    def test_the_retry_constructor_names_its_reason(self) -> None:
        assert RetryDecision.retry(attempt_number=1, delay_seconds=1.0).reason == REASON_TRANSIENT


class TestAttemptOnTheEntry:
    """Where the count lives, and what it survives."""

    def test_an_entry_starts_at_its_first_attempt(self) -> None:
        assert an_entry().attempt == 1
        assert not an_entry().is_retry

    def test_a_zeroth_attempt_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="attempt"):
            QueueEntry(url=URL(PAGE), depth=0, discovered_at=START, attempt=0)

    def test_for_retry_advances_the_count_and_preserves_everything_else(self) -> None:
        entry = QueueEntry(
            url=URL(PAGE),
            depth=3,
            discovered_at=START,
            priority=CrawlPriority.HIGH,
            parent=URL(ORIGIN),
        )
        retried = entry.for_retry()
        assert retried.attempt == 2
        assert retried.is_retry
        assert retried.depth == 3
        assert retried.priority is CrawlPriority.HIGH
        assert retried.parent == URL(ORIGIN)
        assert retried.discovered_at == START

    def test_the_original_entry_is_unchanged(self) -> None:
        entry = an_entry()
        entry.for_retry()
        assert entry.attempt == 1

    async def test_the_attempt_survives_the_journal(self, tmp_path: Path) -> None:
        path = tmp_path / "frontier.db"
        frontier = DurableFrontier(
            LocalFrontier(_a_frontier_config(), clock=FakeClock()), SqliteFrontierStore(path)
        )
        await frontier.enqueue(an_entry(attempt=3))
        await frontier.aclose()

        restarted = DurableFrontier(
            LocalFrontier(_a_frontier_config(), clock=FakeClock()), SqliteFrontierStore(path)
        )
        await restarted.recover()
        recovered = await restarted.dequeue()
        await restarted.aclose()
        assert recovered is not None
        assert recovered.attempt == 3

    async def test_a_journal_without_the_field_recovers_at_the_first_attempt(
        self, tmp_path: Path
    ) -> None:
        """A journal written before retries existed must still be readable."""
        import json
        import sqlite3

        path = tmp_path / "frontier.db"
        frontier = DurableFrontier(
            LocalFrontier(_a_frontier_config(), clock=FakeClock()), SqliteFrontierStore(path)
        )
        await frontier.enqueue(an_entry(attempt=2))
        await frontier.aclose()

        # Rewrite the row as an older build would have written it.
        connection = sqlite3.connect(path)
        (payload,) = connection.execute("SELECT payload FROM pending").fetchone()
        document = json.loads(payload)
        del document["attempt"]
        connection.execute("UPDATE pending SET payload = ?", (json.dumps(document),))
        connection.commit()
        connection.close()

        restarted = DurableFrontier(
            LocalFrontier(_a_frontier_config(), clock=FakeClock()), SqliteFrontierStore(path)
        )
        await restarted.recover()
        recovered = await restarted.dequeue()
        await restarted.aclose()
        assert recovered is not None
        assert recovered.attempt == 1


class TestBackoffEnforcement:
    """The fourth brake, in the controller that already held three."""

    def _controller(self, clock: FakeClock) -> PolitenessController:
        return PolitenessController(a_rate_config(), clock=clock)

    def test_a_backoff_holds_the_domain(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 30.0)
        assert not controller.can_dispatch(domain)

    def test_it_expires(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 30.0)
        clock.advance(31)
        assert controller.can_dispatch(domain)

    def test_it_is_reported_as_its_own_reason(self) -> None:
        from crawler.core.models import DispatchCandidate

        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 30.0)
        decision = controller.evaluate(DispatchCandidate.from_entry(an_entry(), 1))
        assert not decision.allowed
        assert decision.reason == REASON_RETRY_BACKOFF

    def test_a_later_backoff_extends_and_an_earlier_one_does_not_shorten(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 60.0)
        controller.register_retry_backoff(domain, 5.0)
        assert controller.retry_backoff_for(domain) == START + timedelta(seconds=60)
        controller.register_retry_backoff(domain, 120.0)
        assert controller.retry_backoff_for(domain) == START + timedelta(seconds=120)

    def test_a_zero_backoff_holds_nothing(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 0.0)
        assert controller.can_dispatch(domain)

    def test_a_negative_backoff_is_refused(self) -> None:
        controller = self._controller(FakeClock(START))
        with pytest.raises(RateLimiterError, match="must be >= 0"):
            controller.register_retry_backoff(DomainName("example.com"), -1.0)

    def test_the_domain_waits_for_the_longest_constraint(self) -> None:
        """A backoff never shortens a Retry-After the site itself set."""
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_after(domain, START + timedelta(seconds=300))
        controller.register_retry_backoff(domain, 10.0)
        clock.advance(20)
        assert not controller.can_dispatch(domain)

    def test_a_retry_after_never_shortens_a_longer_backoff(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 300.0)
        controller.register_retry_after(domain, START + timedelta(seconds=10))
        clock.advance(20)
        assert not controller.can_dispatch(domain)

    def test_the_next_wakeup_accounts_for_it(self) -> None:
        """Or an idle worker would wake, find the domain held, and sleep again."""
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 45.0)
        assert controller.next_wakeup([domain]) == START + timedelta(seconds=45)

    def test_the_wakeup_is_the_latest_of_the_constraints(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_after(domain, START + timedelta(seconds=20))
        controller.register_retry_backoff(domain, 90.0)
        assert controller.next_wakeup([domain]) == START + timedelta(seconds=90)

    def test_the_snapshot_reports_it_apart_from_a_retry_after(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 30.0)
        snapshot = controller.snapshot()
        assert snapshot.retry_backoff_domains == (domain,)
        assert snapshot.retry_after_domains == ()
        view = snapshot.view_for(domain)
        assert view is not None and view.blocked

    def test_it_can_be_cleared(self) -> None:
        clock = FakeClock(START)
        controller = self._controller(clock)
        domain = DomainName("example.com")
        controller.register_retry_backoff(domain, 30.0)
        controller.clear_retry_backoff(domain)
        assert controller.can_dispatch(domain)

    def test_the_controller_satisfies_the_sink_port(self) -> None:
        sink: RetryBackoffSink = self._controller(FakeClock(START))
        sink.register_retry_backoff(DomainName("example.com"), 1.0)


class TestCrawlRetrying:
    """The pipeline, end to end, over a fake web that fails and recovers."""

    async def test_a_network_failure_schedules_a_retry(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(),
        )
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.FETCH_FAILED
        assert outcome.retry_scheduled
        assert outcome.retry_delay_seconds == 1.0
        assert await harness.scheduler.pending() == 1

    async def test_the_second_attempt_carries_its_number(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            heals_after={PAGE: 1},
            retry=a_retry_config(),
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        harness.clock.advance(5)
        outcome = await harness.service.crawl_once()
        assert outcome.attempt == 2
        assert outcome.status is CrawlStatus.COMPLETED

    async def test_a_transient_failure_recovers(self) -> None:
        """The whole point: a host that fails once is crawled anyway."""
        web = FakeWeb().add(PAGE, [f"{ORIGIN}/page-1"]).add(f"{ORIGIN}/page-1")
        harness = Harness(
            web,
            fetch_errors={PAGE: NetworkError("connection reset")},
            heals_after={PAGE: 1},
            retry=a_retry_config(),
        )
        await harness.seed(PAGE)
        for _ in range(10):
            outcome = await harness.service.crawl_once()
            if outcome.is_idle:
                harness.clock.advance(5)
        assert PAGE in harness.pages_fetched()
        assert f"{ORIGIN}/page-1" in harness.pages_fetched()

    async def test_a_retryable_status_is_retried_and_never_parsed(self) -> None:
        web = FakeWeb().add(PAGE, [f"{ORIGIN}/page-1"], status=503)
        harness = Harness(web, retry=a_retry_config())
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.FETCH_FAILED
        assert outcome.status_code == 503
        assert outcome.retry_scheduled
        assert outcome.discovered_links == 0

    async def test_a_healed_status_completes_on_the_retry(self) -> None:
        web = FakeWeb().add(PAGE, status=503, heals_after=1)
        harness = Harness(web, retry=a_retry_config())
        await harness.seed(PAGE)
        first = await harness.service.crawl_once()
        harness.clock.advance(5)
        second = await harness.service.crawl_once()
        assert first.status is CrawlStatus.FETCH_FAILED
        assert second.status is CrawlStatus.COMPLETED
        assert second.attempt == 2

    async def test_a_permanent_status_is_not_retried(self) -> None:
        web = FakeWeb().add(PAGE, status=404)
        harness = Harness(web, retry=a_retry_config())
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert not outcome.retry_scheduled
        assert not outcome.retry_exhausted
        assert await harness.scheduler.pending() == 0

    async def test_max_attempts_is_respected(self) -> None:
        """The anti-regression: a dead host costs a budget, not a loop."""
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(max_attempts=3),
        )
        await harness.seed(PAGE)
        for _ in range(20):
            outcome = await harness.service.crawl_once()
            if outcome.is_idle:
                break
            harness.clock.advance(120)
        assert harness.fetcher.attempts(PAGE) == 3
        assert await harness.scheduler.pending() == 0

    async def test_the_final_failure_reports_exhaustion(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(max_attempts=2),
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        harness.clock.advance(120)
        final = await harness.service.crawl_once()
        assert final.retry_exhausted
        assert not final.retry_scheduled

    async def test_the_backoff_holds_the_domain_before_the_retry(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(base_delay_seconds=30.0),
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        assert not harness.politeness.can_dispatch(DomainName("example.com"))
        assert (await harness.service.crawl_once()).is_idle
        harness.clock.advance(31)
        assert harness.politeness.can_dispatch(DomainName("example.com"))

    async def test_a_retried_entry_keeps_its_depth(self) -> None:
        web = FakeWeb().add(PAGE, [f"{ORIGIN}/deep"]).add(f"{ORIGIN}/deep")
        harness = Harness(
            web,
            fetch_errors={f"{ORIGIN}/deep": NetworkError("reset")},
            heals_after={f"{ORIGIN}/deep": 1},
            retry=a_retry_config(),
        )
        await harness.seed(PAGE)
        for _ in range(10):
            outcome = await harness.service.crawl_once()
            if outcome.is_idle:
                harness.clock.advance(5)
        entry_depths = [o for o in harness.pages_fetched() if o == f"{ORIGIN}/deep"]
        assert len(entry_depths) == 2

    async def test_a_parse_failure_is_never_retried(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(web, parse_errors=[PAGE], retry=a_retry_config())
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.PARSE_FAILED
        assert not outcome.retry_scheduled
        assert await harness.scheduler.pending() == 0

    async def test_a_robots_denial_is_never_retried(self) -> None:
        web = FakeWeb().add(PAGE).add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        harness = Harness(web, robots=a_robots_config(), retry=a_retry_config())
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.ROBOTS_DENIED
        assert not outcome.retry_scheduled
        assert await harness.scheduler.pending() == 0

    async def test_a_full_frontier_contains_the_failed_requeue(self) -> None:
        """Unreachable with one worker, which always frees the slot it refills,
        so the frontier is made to refuse instead. Under real concurrency a
        peer worker takes that slot, and the crawl must survive losing the
        retry rather than the iteration raising."""
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(),
            frontier=_RefusingFrontier(
                LocalFrontier(_a_frontier_config(), clock=FakeClock()), refuse_after=1
            ),
        )
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.FETCH_FAILED
        assert not outcome.retry_scheduled
        assert "could not be queued" in (outcome.failure_reason or "")

    def test_the_backoff_is_registered_before_the_requeue(self) -> None:
        """Or a peer worker could dispatch the retry with no wait at all."""
        from crawler.application.services.crawler_service import CrawlerService

        source = inspect.getsource(CrawlerService._requeue)
        assert source.index(".register_retry_backoff(") < source.index(".submit(")


class TestRetryDisabled:
    """A node without a retry policy must behave exactly as it did before."""

    async def test_a_failure_is_reported_and_not_requeued(self) -> None:
        web = FakeWeb().add(PAGE)
        harness = Harness(web, fetch_errors={PAGE: FetchTimeoutError("timed out")})
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.FETCH_FAILED
        assert not outcome.retry_scheduled
        assert not outcome.retry_exhausted
        assert outcome.attempt == 1
        assert await harness.scheduler.pending() == 0

    async def test_a_transient_status_is_parsed_like_any_other_response(self) -> None:
        """The behaviour a retrying node changes, and this one must not."""
        web = FakeWeb().add(PAGE, [f"{ORIGIN}/page-1"], status=503).add(f"{ORIGIN}/page-1")
        harness = Harness(web)
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.COMPLETED
        assert outcome.status_code == 503
        assert outcome.discovered_links == 1

    async def test_an_explicitly_disabled_policy_behaves_the_same(self) -> None:
        web = FakeWeb().add(PAGE, status=503)
        harness = Harness(web, retry=a_retry_config(enabled=False))
        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.COMPLETED
        assert not outcome.retry_scheduled


class TestRetryEvents:
    """What the stream says about a retry."""

    async def test_a_scheduled_retry_is_published(self) -> None:
        from crawler.infrastructure.messaging import InlineEventDispatcher

        recorder = _Recorder()
        dispatcher = InlineEventDispatcher()
        dispatcher.subscribe(recorder)
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(),
            events=dispatcher,
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        scheduled = [e for e in recorder.events if isinstance(e, RetryScheduled)]
        assert len(scheduled) == 1
        assert scheduled[0].attempt_number == 1
        assert scheduled[0].next_attempt_number == 2
        assert scheduled[0].delay_seconds == 1.0
        assert scheduled[0].failure == "FetchTimeoutError"
        assert scheduled[0].status_code is None

    async def test_a_retryable_status_names_itself_in_the_event(self) -> None:
        from crawler.infrastructure.messaging import InlineEventDispatcher

        recorder = _Recorder()
        dispatcher = InlineEventDispatcher()
        dispatcher.subscribe(recorder)
        harness = Harness(
            FakeWeb().add(PAGE, status=503), retry=a_retry_config(), events=dispatcher
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        scheduled = [e for e in recorder.events if isinstance(e, RetryScheduled)]
        assert scheduled[0].failure == "http-503"
        assert scheduled[0].status_code == 503

    async def test_exhaustion_is_published_once(self) -> None:
        from crawler.infrastructure.messaging import InlineEventDispatcher

        recorder = _Recorder()
        dispatcher = InlineEventDispatcher()
        dispatcher.subscribe(recorder)
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(max_attempts=2),
            events=dispatcher,
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        harness.clock.advance(120)
        await harness.service.crawl_once()
        exhausted = [e for e in recorder.events if isinstance(e, RetryExhausted)]
        assert len(exhausted) == 1
        assert exhausted[0].attempts == 2

    async def test_the_retry_is_announced_after_the_url_is_queued(self) -> None:
        """The event says the retry *was* queued, not that one was intended."""
        from crawler.core.events import URLQueued
        from crawler.infrastructure.messaging import InlineEventDispatcher

        recorder = _Recorder()
        dispatcher = InlineEventDispatcher()
        dispatcher.subscribe(recorder)
        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(),
            events=dispatcher,
        )
        await harness.seed(PAGE)
        recorder.events.clear()
        await harness.service.crawl_once()
        types = [type(event).__name__ for event in recorder.events]
        assert types.index(URLQueued.__name__) < types.index(RetryScheduled.__name__)

    async def test_nothing_is_published_when_a_failure_is_permanent(self) -> None:
        from crawler.infrastructure.messaging import InlineEventDispatcher

        recorder = _Recorder()
        dispatcher = InlineEventDispatcher()
        dispatcher.subscribe(recorder)
        harness = Harness(
            FakeWeb().add(PAGE, status=404), retry=a_retry_config(), events=dispatcher
        )
        await harness.seed(PAGE)
        await harness.service.crawl_once()
        assert not [e for e in recorder.events if isinstance(e, RetryScheduled | RetryExhausted)]


class TestProgressAndMetrics:
    """What the loop counts, and what the metrics report."""

    async def test_the_loop_counts_a_scheduled_retry(self) -> None:
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(),
        )
        await harness.seed(PAGE)
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)
        await loop.run_once()
        progress = loop.progress()
        assert progress.retries_scheduled == 1
        assert progress.retry_attempts == 0
        assert progress.retries_pending == 1
        assert progress.retry_delay_seconds == 1.0

    async def test_the_loop_counts_a_successful_retry(self) -> None:
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb().add(PAGE, status=503, heals_after=1)
        harness = Harness(web, retry=a_retry_config())
        await harness.seed(PAGE)
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)
        await loop.run_once()
        harness.clock.advance(10)
        await loop.run_once()
        progress = loop.progress()
        assert progress.retry_attempts == 1
        assert progress.retry_successes == 1
        assert progress.retry_failures == 0
        assert progress.retries_pending == 0

    async def test_the_loop_counts_a_failed_retry_and_its_exhaustion(self) -> None:
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb().add(PAGE)
        harness = Harness(
            web,
            fetch_errors={PAGE: FetchTimeoutError("timed out")},
            retry=a_retry_config(max_attempts=2),
        )
        await harness.seed(PAGE)
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)
        await loop.run_once()
        harness.clock.advance(120)
        await loop.run_once()
        progress = loop.progress()
        assert progress.retry_attempts == 1
        assert progress.retry_failures == 1
        assert progress.retry_successes == 0
        assert progress.retries_exhausted == 1

    def test_pending_retries_never_goes_negative(self) -> None:
        """A retry scheduled before a restart is attempted after it."""
        from crawler.core.models import CrawlProgress

        assert CrawlProgress(retries_scheduled=0, retry_attempts=5).retries_pending == 0

    def test_the_mean_delay_is_absent_before_anything_is_retried(self) -> None:
        from crawler.core.models import CrawlProgress

        assert CrawlProgress().mean_retry_delay_seconds is None


class TestArchitecture:
    """Guards. Each one fails the build if a boundary is crossed later."""

    def test_the_application_layer_never_names_the_retry_algorithm(self) -> None:
        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = _executable_source(path)
            for forbidden in ("ExponentialBackoffRetryPolicy", "infrastructure.scheduling"):
                assert forbidden not in source, f"{path.name} names {forbidden!r}"

    def test_the_crawler_service_computes_no_backoff(self) -> None:
        """No multiplier, no exponent, no comparison against an attempt budget."""
        import ast

        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        for forbidden in ("multiplier", "max_attempts", "base_delay", "max_delay"):
            assert forbidden not in source, f"the crawler service computes {forbidden!r}"
        # No exponentiation anywhere: growing a delay is the one arithmetic
        # this file must never contain, and `**` in raw text also spells
        # keyword unpacking, which it legitimately does contain.
        tree = ast.parse(Path(crawler_service.__file__).read_text(encoding="utf-8"))
        assert not [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.BinOp | ast.AugAssign) and isinstance(node.op, ast.Pow)
        ], "the crawler service raises something to a power"

    def test_the_crawler_service_names_no_status_code(self) -> None:
        """Which statuses are transient is the policy's answer, asked not derived."""
        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        for forbidden in ("503", "429", "500", "retry_status_codes"):
            assert forbidden not in source, f"the crawler service names {forbidden!r}"

    def test_the_retry_algorithm_lives_only_in_infrastructure(self) -> None:
        import crawler.core as core

        root = Path(core.__file__).parent
        for path in root.rglob("*.py"):
            source = _executable_source(path)
            assert "_JITTER_FLOOR" not in source, f"{path.name} holds the backoff algorithm"

    def test_the_retry_ports_are_synchronous(self) -> None:
        """A decision on the crawl path must not be able to suspend."""
        assert not inspect.iscoroutinefunction(RetryPolicy.decide)
        assert not inspect.iscoroutinefunction(RetryPolicy.is_transient_status)
        assert not inspect.iscoroutinefunction(RetryBackoffSink.register_retry_backoff)

    def test_the_policy_satisfies_its_port(self) -> None:
        policy: RetryPolicy = a_policy()
        assert isinstance(policy.decide(a_failure()), RetryDecision)

    def test_the_policy_holds_no_state_between_decisions(self) -> None:
        """A per-URL table would be a leak; the count travels on the entry."""
        policy = a_policy()
        assert policy.__slots__ == ("_config", "_random")

    def test_the_policy_reads_no_clock(self) -> None:
        import crawler.infrastructure.scheduling.retry as retry_module

        source = _executable_source(Path(retry_module.__file__))
        for forbidden in ("datetime", "time.", "Clock"):
            assert forbidden not in source, f"the retry policy reads {forbidden!r}"

    def test_the_crawler_service_still_holds_no_timer(self) -> None:
        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        assert "asyncio.sleep" not in source
        assert "while " not in source


class _RefusingFrontier:
    """A frontier that stops accepting work after ``refuse_after`` enqueues.

    Delegates everything else to a real :class:`LocalFrontier`, so the crawl
    under test is the production one everywhere except the single call the
    test is about.
    """

    def __init__(self, inner: LocalFrontier, *, refuse_after: int) -> None:
        self._inner = inner
        self._refuse_after = refuse_after
        self._accepted = 0

    async def enqueue(self, entry: QueueEntry) -> None:
        if self._accepted >= self._refuse_after:
            raise FrontierFullError("frontier is full")
        self._accepted += 1
        await self._inner.enqueue(entry)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _executable_source(path: Path) -> str:
    """Return ``path``'s code with every docstring and comment removed.

    A guard that greps raw source cannot tell an algorithm from a sentence
    explaining why the algorithm is elsewhere, and this milestone's files are
    full of the latter. Re-emitting the parsed tree drops comments, and
    stripping the leading string-literal statements drops docstrings, leaving
    only what the module actually does.
    """
    import ast

    tree = ast.parse(path.read_text(encoding="utf-8"))
    holders = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
    for node in ast.walk(tree):
        if not isinstance(node, holders):
            continue
        body = node.body
        if (
            body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            node.body = body[1:] or [ast.Pass()]
    return ast.unparse(tree)


class _Recorder:
    """Remembers every event it is handed, in order."""

    def __init__(self) -> None:
        self.events: list[object] = []

    @property
    def name(self) -> str:
        return "recorder"

    def handle(self, event: object) -> None:
        self.events.append(event)


def _a_frontier_config() -> FrontierConfig:
    """Return frontier settings sized for the journal tests."""
    return FrontierConfig(max_size=100, aging_interval_cycles=100)
