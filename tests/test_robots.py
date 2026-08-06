"""Milestone 16 — Web Standards Compliance.

Six groups, in the order a reader would want them: what a ``robots.txt``
*says*, how a path is *matched* against it, how rules are *held*, what the
policy *decides*, how the crawl *behaves* as a result, and what the
architecture must keep being true.

The policy under test is always the production class. What is substituted is
the network, and only the network — the same substitution the crawl-loop suite
makes, for the same reason: a test that faked the parser or the cache would
leave the thing being tested unexercised.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from crawler.application.services.crawler_service import CrawlerService
from crawler.core.config import RobotsConfig
from crawler.core.domain import CrawlStatus, RobotsDirective, RobotsStatus
from crawler.core.exceptions import ConfigurationError, NetworkError
from crawler.core.models import (
    REASON_DISALLOWED,
    REASON_UNREACHABLE,
    FetchContext,
    FetchResult,
    RobotsRule,
    RobotsRules,
    RobotsVerdict,
)
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.http import (
    MAX_CRAWL_DELAY_SECONDS,
    ROBOTS_PATH,
    CachingRobotsPolicy,
    RobotsMatcher,
    RobotsTxtParser,
    origin_of,
    path_of,
    product_token,
    robots_url_for,
)
from crawler.infrastructure.scheduling import REASON_CRAWL_DELAY, PolitenessController
from tests.crawl_support import (
    FakeClock,
    FakeFetcher,
    FakeWeb,
    Harness,
    a_crawler_config,
    a_rate_config,
    a_robots_config,
)

AGENT = "TestCrawler/1.0"
ORIGIN = "https://example.com"
START = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)


def a_parser(user_agent: str = AGENT) -> RobotsTxtParser:
    """Return a parser reading on behalf of ``user_agent``."""
    return RobotsTxtParser(user_agent)


def parse(text: str, *, user_agent: str = AGENT, ttl: float = 3600.0) -> RobotsRules:
    """Parse ``text`` as the rules applying to ``user_agent``."""
    return a_parser(user_agent).parse(
        text,
        origin=ORIGIN,
        fetched_at=START,
        expires_at=START + timedelta(seconds=ttl),
    )


def matcher_for(text: str, *, user_agent: str = AGENT) -> RobotsMatcher:
    """Return a matcher over the rules ``text`` declares for ``user_agent``."""
    return RobotsMatcher(parse(text, user_agent=user_agent).rules)


def a_policy(
    web: FakeWeb,
    *,
    clock: FakeClock | None = None,
    config: RobotsConfig | None = None,
    user_agent: str = AGENT,
) -> CachingRobotsPolicy:
    """Return a policy fetching from ``web``."""
    the_clock = clock if clock is not None else FakeClock(START)
    return CachingRobotsPolicy(
        FakeFetcher(web, clock=the_clock),
        config if config is not None else a_robots_config(),
        a_crawler_config(),
        clock=the_clock,
    )


def a_web_with(text: str, *, status: int = 200, origin: str = ORIGIN) -> FakeWeb:
    """Return a site publishing ``text`` as its ``robots.txt``."""
    return FakeWeb().add_robots(origin, text, status=status)


class SuspendingFetcher:
    """A fetcher that yields to the event loop before answering.

    :class:`FakeFetcher` completes without ever awaiting anything, so
    concurrent callers of it never actually interleave: the first one runs to
    completion — cache included — before the second starts. That is fine for
    every other test and useless for this one, because it means the
    single-flight path is never reached.

    One real suspension point is the whole of this class, and it is what makes
    the concurrency tests exercise what a real network would.
    """

    __slots__ = ("_inner",)

    def __init__(self, inner: FakeFetcher) -> None:
        self._inner = inner

    async def fetch(self, context: FetchContext) -> FetchResult:
        await asyncio.sleep(0)
        return await self._inner.fetch(context)


# ---------------------------------------------------------------------------
# 1. Parsing — what the file says
# ---------------------------------------------------------------------------


class TestParsing:
    """The published text, turned into the rules that apply to this crawler."""

    def test_disallow_is_recorded(self) -> None:
        rules = parse("User-agent: *\nDisallow: /private")
        assert rules.rules == (RobotsRule(pattern="/private", allow=False),)
        assert rules.status is RobotsStatus.FETCHED

    def test_allow_is_recorded(self) -> None:
        rules = parse("User-agent: *\nDisallow: /a\nAllow: /a/b")
        assert [(rule.pattern, rule.allow) for rule in rules.rules] == [
            ("/a", False),
            ("/a/b", True),
        ]

    def test_empty_disallow_is_not_a_rule(self) -> None:
        """``Disallow:`` with nothing after it is the way to permit everything.

        Reading it as a rule matching every path would invert the meaning of
        the commonest line in the format.
        """
        rules = parse("User-agent: *\nDisallow:")
        assert rules.is_empty

    def test_an_empty_file_restricts_nothing(self) -> None:
        assert parse("").is_empty

    def test_a_file_of_only_comments_restricts_nothing(self) -> None:
        assert parse("# nothing to see\n# really\n").is_empty

    def test_comments_are_stripped_from_values(self) -> None:
        rules = parse("User-agent: *\nDisallow: /tmp  # legacy")
        assert rules.rules[0].pattern == "/tmp"

    def test_field_names_are_case_insensitive(self) -> None:
        rules = parse("USER-AGENT: *\nDISALLOW: /x")
        assert rules.rules == (RobotsRule(pattern="/x", allow=False),)

    def test_lines_without_a_colon_are_ignored(self) -> None:
        rules = parse("User-agent: *\nthis is not a directive\nDisallow: /x")
        assert rules.rules == (RobotsRule(pattern="/x", allow=False),)

    def test_unknown_fields_are_ignored(self) -> None:
        """A file may address instructions to somebody else and still bind us."""
        rules = parse("Sitemap: https://example.com/s.xml\nUser-agent: *\nDisallow: /x")
        assert rules.rules == (RobotsRule(pattern="/x", allow=False),)

    def test_a_rule_before_any_heading_is_ignored(self) -> None:
        """A stray first line must not silently restrict every crawler."""
        assert parse("Disallow: /everything").is_empty

    def test_patterns_are_rooted(self) -> None:
        """A rule matched against a path must start where a path starts."""
        assert parse("User-agent: *\nDisallow: private").rules[0].pattern == "/private"

    def test_wildcard_patterns_are_kept_verbatim(self) -> None:
        rules = parse("User-agent: *\nDisallow: /*.php$")
        assert rules.rules[0].pattern == "/*.php$"

    def test_our_group_is_preferred_over_the_wildcard(self) -> None:
        rules = parse(
            "User-agent: *\nDisallow: /everything\n\nUser-agent: testcrawler\nDisallow: /ours"
        )
        assert rules.rules == (RobotsRule(pattern="/ours", allow=False),)

    def test_the_wildcard_applies_when_we_have_no_group(self) -> None:
        rules = parse("User-agent: otherbot\nDisallow: /theirs\n\nUser-agent: *\nDisallow: /ours")
        assert rules.rules == (RobotsRule(pattern="/ours", allow=False),)

    def test_a_file_addressing_nobody_we_match_restricts_nothing(self) -> None:
        assert parse("User-agent: otherbot\nDisallow: /").is_empty

    def test_group_selection_is_exact_not_substring(self) -> None:
        """``badtestcrawler`` must not capture rules written for us.

        Nor may our token capture theirs. A crawler quietly obeying somebody
        else's restrictions is as wrong as one ignoring its own.
        """
        assert parse("User-agent: badtestcrawler\nDisallow: /").is_empty

    def test_consecutive_headings_share_one_group(self) -> None:
        rules = parse("User-agent: otherbot\nUser-agent: testcrawler\nDisallow: /shared")
        assert rules.rules == (RobotsRule(pattern="/shared", allow=False),)

    def test_a_heading_after_a_rule_starts_a_new_group(self) -> None:
        """Even without a blank line: files that omit them are common."""
        rules = parse("User-agent: otherbot\nDisallow: /theirs\nUser-agent: testcrawler\n")
        assert rules.is_empty

    def test_a_group_named_twice_accumulates(self) -> None:
        rules = parse("User-agent: *\nDisallow: /a\n\nUser-agent: *\nDisallow: /b")
        assert [rule.pattern for rule in rules.rules] == ["/a", "/b"]

    def test_agent_names_are_matched_case_insensitively(self) -> None:
        rules = parse("User-agent: TESTCRAWLER\nDisallow: /x")
        assert rules.rules == (RobotsRule(pattern="/x", allow=False),)

    def test_crawl_delay_is_read(self) -> None:
        assert parse("User-agent: *\nCrawl-delay: 2.5").crawl_delay_seconds == 2.5

    def test_an_unreadable_crawl_delay_is_discarded(self) -> None:
        """Not clamped to zero — zero is a real instruction meaning "no delay"."""
        assert parse("User-agent: *\nCrawl-delay: soon").crawl_delay_seconds is None

    def test_a_negative_crawl_delay_is_discarded(self) -> None:
        assert parse("User-agent: *\nCrawl-delay: -5").crawl_delay_seconds is None

    def test_a_zero_crawl_delay_is_kept(self) -> None:
        assert parse("User-agent: *\nCrawl-delay: 0").crawl_delay_seconds == 0.0

    def test_crawl_delay_belongs_to_its_group(self) -> None:
        rules = parse(
            "User-agent: otherbot\nCrawl-delay: 60\n\nUser-agent: *\nDisallow: /x\nCrawl-delay: 1"
        )
        assert rules.crawl_delay_seconds == 1.0

    def test_expiry_is_carried_on_the_rules(self) -> None:
        rules = parse("User-agent: *\nDisallow: /x", ttl=100.0)
        assert rules.expires_at == START + timedelta(seconds=100)
        assert not rules.expired_at(START + timedelta(seconds=99))
        assert rules.expired_at(START + timedelta(seconds=100))

    def test_rule_renders_as_the_line_it_came_from(self) -> None:
        assert str(RobotsRule(pattern="/x", allow=False)) == "Disallow: /x"
        assert str(RobotsRule(pattern="/x", allow=True)) == "Allow: /x"


class TestProductToken:
    """Which name in a ``robots.txt`` addresses this crawler."""

    @pytest.mark.parametrize(
        ("user_agent", "expected"),
        [
            ("DistributedCrawler/1.0", "distributedcrawler"),
            ("TestCrawler/1.0 (+https://example.com/bot)", "testcrawler"),
            ("SimpleBot", "simplebot"),
            ("MixedCase/2", "mixedcase"),
            ("", ""),
        ],
    )
    def test_the_version_is_dropped(self, user_agent: str, expected: str) -> None:
        """Sites write the product name; the instruction outlives the version."""
        assert product_token(user_agent) == expected


# ---------------------------------------------------------------------------
# 2. Matching — which rule governs a path
# ---------------------------------------------------------------------------


class TestMatching:
    """RFC 9309's matching algorithm, over already-parsed rules."""

    def test_a_path_no_rule_mentions_is_allowed(self) -> None:
        """Silence means consent: robots.txt is a list of exclusions."""
        assert matcher_for("User-agent: *\nDisallow: /private").allows("/public")

    def test_a_disallowed_prefix_blocks_everything_under_it(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /private")
        assert not matcher.allows("/private")
        assert not matcher.allows("/private/page")
        assert not matcher.allows("/privateer")

    def test_disallow_root_blocks_everything(self) -> None:
        assert not matcher_for("User-agent: *\nDisallow: /").allows("/anything")

    def test_the_longest_match_wins(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /a\nAllow: /a/b")
        assert not matcher.allows("/a/x")
        assert matcher.allows("/a/b/c")

    def test_allow_beats_disallow_at_equal_length(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /page\nAllow: /page")
        assert matcher.allows("/page")

    def test_rule_order_does_not_decide(self) -> None:
        """Specificity does, so the two orderings must agree."""
        forwards = matcher_for("User-agent: *\nDisallow: /a\nAllow: /a/b")
        backwards = matcher_for("User-agent: *\nAllow: /a/b\nDisallow: /a")
        assert forwards.allows("/a/b/c") == backwards.allows("/a/b/c") is True

    def test_a_wildcard_matches_any_sequence(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /*/private")
        assert not matcher.allows("/a/private")
        assert not matcher.allows("/a/b/private")
        assert matcher.allows("/private")

    def test_a_trailing_dollar_anchors_the_pattern(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /*.php$")
        assert not matcher.allows("/index.php")
        assert matcher.allows("/index.php?q=1")
        assert matcher.allows("/index.phps")

    def test_a_dollar_without_a_wildcard_anchors_too(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /exact$")
        assert not matcher.allows("/exact")
        assert matcher.allows("/exact/more")

    def test_a_dollar_inside_a_pattern_is_a_literal(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /a$b")
        assert not matcher.allows("/a$b/c")
        assert matcher.allows("/a")

    def test_regex_metacharacters_are_literal(self) -> None:
        """A pattern is not a regular expression, whatever it happens to contain."""
        matcher = matcher_for("User-agent: *\nDisallow: /a.b+c")
        assert not matcher.allows("/a.b+c")
        assert matcher.allows("/axbxc")

    def test_the_governing_rule_is_reported(self) -> None:
        matcher = matcher_for("User-agent: *\nDisallow: /a\nAllow: /a/b")
        governing = matcher.governing("/a/b/c")
        assert governing is not None
        assert str(governing) == "Allow: /a/b"

    def test_no_governing_rule_for_an_unmentioned_path(self) -> None:
        assert matcher_for("User-agent: *\nDisallow: /a").governing("/z") is None

    def test_an_empty_matcher_allows_everything(self) -> None:
        assert RobotsMatcher(()).allows("/anything")
        assert RobotsMatcher(()).rule_count == 0


class TestUrlDecomposition:
    """Turning a URL into the origin it belongs to and the path a rule sees."""

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://example.com/a", "https://example.com"),
            ("https://example.com:443/a", "https://example.com"),
            ("http://example.com:80/a", "http://example.com"),
            ("https://example.com:8443/a", "https://example.com:8443"),
            ("http://example.com/a", "http://example.com"),
        ],
    )
    def test_default_ports_are_dropped(self, url: str, expected: str) -> None:
        """So two spellings of one origin share one cache entry."""
        assert origin_of(URL(url)) == expected

    def test_scheme_separates_origins(self) -> None:
        """One host may publish different rules on http and https."""
        assert origin_of(URL("http://example.com/a")) != origin_of(URL("https://example.com/a"))

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://example.com/a/b", "/a/b"),
            ("https://example.com", "/"),
            ("https://example.com/", "/"),
            ("https://example.com/search?q=x", "/search?q=x"),
        ],
    )
    def test_the_query_is_part_of_the_path(self, url: str, expected: str) -> None:
        """``Disallow: /search?q=`` is a rule a site is entitled to write."""
        assert path_of(URL(url)) == expected

    def test_robots_lives_at_a_fixed_path(self) -> None:
        assert robots_url_for(ORIGIN) == URL("https://example.com/robots.txt")
        assert ROBOTS_PATH == "/robots.txt"


# ---------------------------------------------------------------------------
# 3. The cache — how rules are held
# ---------------------------------------------------------------------------


class TestCache:
    """TTL, bounds, and one retrieval per origin."""

    @pytest.mark.asyncio
    async def test_rules_are_fetched_once_and_reused(self) -> None:
        web = a_web_with("User-agent: *\nDisallow: /private")
        policy = a_policy(web)
        for index in range(5):
            await policy.evaluate(URL(f"{ORIGIN}/page-{index}"))
        assert web.robots_requests() == [f"{ORIGIN}{ROBOTS_PATH}"]
        assert policy.snapshot().cache_hits == 4

    @pytest.mark.asyncio
    async def test_expired_rules_are_fetched_again(self) -> None:
        clock = FakeClock(START)
        web = a_web_with("User-agent: *\nDisallow: /private")
        policy = a_policy(web, clock=clock, config=a_robots_config(ttl_seconds=100.0))
        await policy.evaluate(URL(f"{ORIGIN}/a"))
        clock.advance(101)
        await policy.evaluate(URL(f"{ORIGIN}/b"))
        assert len(web.robots_requests()) == 2

    @pytest.mark.asyncio
    async def test_rules_are_reused_right_up_to_expiry(self) -> None:
        clock = FakeClock(START)
        web = a_web_with("User-agent: *\nDisallow: /private")
        policy = a_policy(web, clock=clock, config=a_robots_config(ttl_seconds=100.0))
        await policy.evaluate(URL(f"{ORIGIN}/a"))
        clock.advance(99)
        await policy.evaluate(URL(f"{ORIGIN}/b"))
        assert len(web.robots_requests()) == 1

    @pytest.mark.asyncio
    async def test_origins_are_cached_separately(self) -> None:
        web = (
            FakeWeb()
            .add_robots("https://a.example", "User-agent: *\nDisallow: /")
            .add_robots("https://b.example", "User-agent: *\nDisallow: /nothing-here")
        )
        policy = a_policy(web)
        assert not (await policy.evaluate(URL("https://a.example/x"))).allowed
        assert (await policy.evaluate(URL("https://b.example/x"))).allowed
        assert policy.snapshot().cached_origins == 2

    @pytest.mark.asyncio
    async def test_the_cache_is_bounded(self) -> None:
        web = FakeWeb()
        for index in range(5):
            web.add_robots(f"https://host-{index}.example", "User-agent: *\nDisallow: /x")
        policy = a_policy(web, config=a_robots_config(cache_size=3))
        for index in range(5):
            await policy.evaluate(URL(f"https://host-{index}.example/page"))
        snapshot = policy.snapshot()
        assert snapshot.cached_origins == 3
        assert snapshot.evictions == 2

    @pytest.mark.asyncio
    async def test_eviction_drops_the_least_recently_used(self) -> None:
        web = FakeWeb()
        for name in ("a", "b", "c"):
            web.add_robots(f"https://{name}.example", "User-agent: *\nDisallow: /x")
        policy = a_policy(web, config=a_robots_config(cache_size=2))
        await policy.evaluate(URL("https://a.example/p"))
        await policy.evaluate(URL("https://b.example/p"))
        # Touching `a` again makes `b` the least recently used.
        await policy.evaluate(URL("https://a.example/q"))
        await policy.evaluate(URL("https://c.example/p"))
        assert policy.rules_for("https://a.example") is not None
        assert policy.rules_for("https://b.example") is None

    @pytest.mark.asyncio
    async def test_concurrent_evaluations_share_one_retrieval(self) -> None:
        """The single-flight guarantee, which is the whole point of the cache.

        Thirty-two workers coming up against one host must not open thirty-two
        connections to fetch one small file — that is the behaviour the
        protocol exists to prevent, performed while asking permission to
        behave well.
        """
        clock = FakeClock(START)
        web = a_web_with("User-agent: *\nDisallow: /private")
        policy = CachingRobotsPolicy(
            SuspendingFetcher(FakeFetcher(web, clock=clock)),
            a_robots_config(),
            a_crawler_config(),
            clock=clock,
        )
        verdicts = await asyncio.gather(
            *(policy.evaluate(URL(f"{ORIGIN}/page-{index}")) for index in range(32))
        )
        assert len(web.robots_requests()) == 1
        assert all(verdict.allowed for verdict in verdicts)
        snapshot = policy.snapshot()
        # Every one of the 32 missed the cache; 31 of them collapsed onto the
        # single request the first one issued.
        assert snapshot.fetches == 1
        assert snapshot.cache_misses == 32
        assert snapshot.cache_hits == 0

    @pytest.mark.asyncio
    async def test_a_collapsed_waiter_gets_the_same_verdict(self) -> None:
        clock = FakeClock(START)
        web = a_web_with("User-agent: *\nDisallow: /private")
        policy = CachingRobotsPolicy(
            SuspendingFetcher(FakeFetcher(web, clock=clock)),
            a_robots_config(),
            a_crawler_config(),
            clock=clock,
        )
        allowed, denied = await asyncio.gather(
            policy.evaluate(URL(f"{ORIGIN}/public")),
            policy.evaluate(URL(f"{ORIGIN}/private/x")),
        )
        assert allowed.allowed
        assert not denied.allowed

    @pytest.mark.asyncio
    async def test_concurrent_evaluations_of_different_origins_each_fetch(self) -> None:
        clock = FakeClock(START)
        web = FakeWeb()
        for index in range(4):
            web.add_robots(f"https://host-{index}.example", "")
        policy = CachingRobotsPolicy(
            SuspendingFetcher(FakeFetcher(web, clock=clock)),
            a_robots_config(),
            a_crawler_config(),
            clock=clock,
        )
        await asyncio.gather(
            *(policy.evaluate(URL(f"https://host-{index}.example/p")) for index in range(4))
        )
        assert len(web.robots_requests()) == 4

    @pytest.mark.asyncio
    async def test_inspecting_the_cache_does_not_fill_it(self) -> None:
        """Asking what a node knows must not change what it knows."""
        policy = a_policy(a_web_with(""))
        assert policy.rules_for(ORIGIN) is None
        assert policy.snapshot().evaluations == 0

    @pytest.mark.asyncio
    async def test_the_hit_ratio_is_none_before_anything_is_asked(self) -> None:
        assert a_policy(a_web_with("")).snapshot().hit_ratio is None


# ---------------------------------------------------------------------------
# 4. The policy — what it decides
# ---------------------------------------------------------------------------


class TestPolicy:
    """Verdicts, including for every way a retrieval can go wrong."""

    @pytest.mark.asyncio
    async def test_an_allowed_url_is_allowed(self) -> None:
        policy = a_policy(a_web_with("User-agent: *\nDisallow: /private"))
        verdict = await policy.evaluate(URL(f"{ORIGIN}/public"))
        assert verdict.allowed
        assert verdict.status is RobotsStatus.FETCHED

    @pytest.mark.asyncio
    async def test_a_disallowed_url_is_denied_and_names_the_rule(self) -> None:
        policy = a_policy(a_web_with("User-agent: *\nDisallow: /private"))
        verdict = await policy.evaluate(URL(f"{ORIGIN}/private/x"))
        assert not verdict.allowed
        assert verdict.reason == REASON_DISALLOWED
        assert verdict.matched_rule == "Disallow: /private"

    @pytest.mark.asyncio
    async def test_a_missing_robots_restricts_nothing(self) -> None:
        """A 404 is a definite answer, not a failure to answer."""
        policy = a_policy(FakeWeb())
        verdict = await policy.evaluate(URL(f"{ORIGIN}/anything"))
        assert verdict.allowed
        assert verdict.status is RobotsStatus.MISSING

    @pytest.mark.parametrize("status", [400, 401, 403, 404, 410, 451])
    @pytest.mark.asyncio
    async def test_every_client_error_means_no_restrictions(self, status: int) -> None:
        policy = a_policy(a_web_with("", status=status))
        assert (await policy.evaluate(URL(f"{ORIGIN}/x"))).status is RobotsStatus.MISSING

    @pytest.mark.parametrize("status", [500, 502, 503])
    @pytest.mark.asyncio
    async def test_a_server_error_denies_by_default(self, status: int) -> None:
        policy = a_policy(a_web_with("User-agent: *\nDisallow: /x", status=status))
        verdict = await policy.evaluate(URL(f"{ORIGIN}/anything"))
        assert not verdict.allowed
        assert verdict.reason == REASON_UNREACHABLE
        assert verdict.status is RobotsStatus.UNREACHABLE

    @pytest.mark.asyncio
    async def test_an_unreachable_host_denies_by_default(self) -> None:
        clock = FakeClock(START)
        fetcher = FakeFetcher(
            FakeWeb(),
            clock=clock,
            errors={f"{ORIGIN}{ROBOTS_PATH}": NetworkError("connection refused")},
        )
        policy = CachingRobotsPolicy(fetcher, a_robots_config(), a_crawler_config(), clock=clock)
        verdict = await policy.evaluate(URL(f"{ORIGIN}/anything"))
        assert not verdict.allowed
        assert verdict.status is RobotsStatus.UNREACHABLE
        assert policy.snapshot().fetch_failures == 1

    @pytest.mark.asyncio
    async def test_on_unreachable_allow_crawls_anyway(self) -> None:
        policy = a_policy(
            a_web_with("", status=503),
            config=a_robots_config(on_unreachable="allow"),
        )
        verdict = await policy.evaluate(URL(f"{ORIGIN}/anything"))
        assert verdict.allowed
        assert verdict.status is RobotsStatus.UNREACHABLE

    @pytest.mark.asyncio
    async def test_an_unreachable_result_is_retried_after_the_ttl(self) -> None:
        """A transient outage must not withhold a host for ever."""
        clock = FakeClock(START)
        web = a_web_with("", status=503)
        policy = a_policy(web, clock=clock, config=a_robots_config(ttl_seconds=60.0))
        assert not (await policy.evaluate(URL(f"{ORIGIN}/a"))).allowed
        clock.advance(61)
        web.add_robots(ORIGIN, "User-agent: *\nDisallow: /nothing-here")
        assert (await policy.evaluate(URL(f"{ORIGIN}/a"))).allowed

    @pytest.mark.asyncio
    async def test_the_crawl_delay_rides_on_the_verdict(self) -> None:
        policy = a_policy(a_web_with("User-agent: *\nCrawl-delay: 3"))
        assert (await policy.evaluate(URL(f"{ORIGIN}/x"))).crawl_delay_seconds == 3.0

    @pytest.mark.asyncio
    async def test_a_denying_verdict_still_carries_the_crawl_delay(self) -> None:
        """The host asks for the pace across the paths it does permit."""
        policy = a_policy(a_web_with("User-agent: *\nDisallow: /x\nCrawl-delay: 4"))
        verdict = await policy.evaluate(URL(f"{ORIGIN}/x"))
        assert not verdict.allowed
        assert verdict.crawl_delay_seconds == 4.0

    @pytest.mark.asyncio
    async def test_an_implausible_crawl_delay_is_capped(self) -> None:
        policy = a_policy(a_web_with("User-agent: *\nCrawl-delay: 86400"))
        verdict = await policy.evaluate(URL(f"{ORIGIN}/x"))
        assert verdict.crawl_delay_seconds == MAX_CRAWL_DELAY_SECONDS

    @pytest.mark.asyncio
    async def test_counters_track_allowed_and_denied(self) -> None:
        policy = a_policy(a_web_with("User-agent: *\nDisallow: /no"))
        await policy.evaluate(URL(f"{ORIGIN}/yes"))
        await policy.evaluate(URL(f"{ORIGIN}/no"))
        snapshot = policy.snapshot()
        assert (snapshot.evaluations, snapshot.allowed, snapshot.denied) == (2, 1, 1)

    @pytest.mark.asyncio
    async def test_the_policy_reports_which_origins_pace_the_crawl(self) -> None:
        web = (
            FakeWeb()
            .add_robots("https://slow.example", "User-agent: *\nCrawl-delay: 5")
            .add_robots("https://fast.example", "")
        )
        policy = a_policy(web)
        await policy.evaluate(URL("https://slow.example/x"))
        await policy.evaluate(URL("https://fast.example/x"))
        assert policy.snapshot().origins_with_crawl_delay == 1

    @pytest.mark.asyncio
    async def test_a_body_over_the_cap_is_read_up_to_it(self) -> None:
        """RFC 9309 §2.5: parse at least 500 KiB, and you may ignore the rest.

        A host with an enormous rules file has still said something about its
        first several thousand paths, and a crawler that refused the file
        would obey none of it.
        """
        padding = "# " + "x" * 200 + "\n"
        text = "User-agent: *\nDisallow: /early\n" + padding * 4000 + "Disallow: /late\n"
        assert len(text.encode()) > 512 * 1024
        policy = a_policy(a_web_with(text))
        assert not (await policy.evaluate(URL(f"{ORIGIN}/early"))).allowed
        assert (await policy.evaluate(URL(f"{ORIGIN}/late"))).allowed

    @pytest.mark.asyncio
    async def test_undecodable_bytes_do_not_stop_the_file_being_read(self) -> None:
        """A file that is not UTF-8 is still mostly readable ASCII.

        Refusing it would obey none of it, which is the opposite of what the
        site asked for.
        """
        web = FakeWeb().add_robots(ORIGIN, b"User-agent: *\nDisallow: /caf\xe9\nDisallow: /plain")
        policy = a_policy(web)
        assert not (await policy.evaluate(URL(f"{ORIGIN}/plain"))).allowed
        assert (await policy.evaluate(URL(f"{ORIGIN}/other"))).allowed

    @pytest.mark.asyncio
    async def test_a_byte_order_mark_does_not_hide_the_first_line(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "﻿User-agent: *\nDisallow: /x")
        policy = a_policy(web)
        assert not (await policy.evaluate(URL(f"{ORIGIN}/x"))).allowed

    def test_a_verdict_renders_for_a_log(self) -> None:
        verdict = RobotsVerdict.deny(
            URL(f"{ORIGIN}/x"),
            reason=REASON_DISALLOWED,
            status=RobotsStatus.FETCHED,
            matched_rule="Disallow: /x",
        )
        assert "denied" in verdict.summary()
        assert "Disallow: /x" in verdict.summary()


# ---------------------------------------------------------------------------
# 5. Configuration
# ---------------------------------------------------------------------------


class TestConfiguration:
    """The five settings, and what each refuses."""

    def test_enforcement_is_on_by_default(self) -> None:
        """The one switch in the schema whose default is the strict position."""
        assert RobotsConfig().enabled is True

    def test_denying_on_unreachable_is_the_default(self) -> None:
        assert RobotsConfig().denies_when_unreachable is True

    def test_defaults_are_the_documented_ones(self) -> None:
        config = RobotsConfig()
        assert config.ttl_seconds == 3600.0
        assert config.cache_size == 4096
        assert config.max_bytes == 512 * 1024

    def test_a_non_positive_ttl_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="ttl_seconds"):
            RobotsConfig(ttl_seconds=0.0)

    def test_a_zero_cache_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="cache_size"):
            RobotsConfig(cache_size=0)

    def test_a_cap_below_the_rfc_floor_is_refused(self) -> None:
        """Below 500 KiB, rules a host may assume were read would be discarded."""
        with pytest.raises(ConfigurationError, match="max_bytes"):
            RobotsConfig(max_bytes=1024)

    def test_an_unrecognised_unreachable_policy_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="on_unreachable"):
            RobotsConfig(on_unreachable="maybe")

    def test_the_loader_reads_every_setting(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        config = ConfigLoader(
            MappingConfigSource(
                {
                    "CRAWLER_ROBOTS_ENABLED": "false",
                    "CRAWLER_ROBOTS_TTL_SECONDS": "120",
                    "CRAWLER_ROBOTS_CACHE_SIZE": "7",
                    "CRAWLER_ROBOTS_MAX_BYTES": str(600 * 1024),
                    "CRAWLER_ROBOTS_ON_UNREACHABLE": "ALLOW",
                }
            )
        ).load()
        assert config.robots.enabled is False
        assert config.robots.ttl_seconds == 120.0
        assert config.robots.cache_size == 7
        assert config.robots.max_bytes == 600 * 1024
        assert config.robots.on_unreachable == "allow"

    def test_the_loader_defaults_to_enforcing(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        assert ConfigLoader(MappingConfigSource({})).load().robots.enabled is True


# ---------------------------------------------------------------------------
# 6. Crawl-delay in the politeness controller
# ---------------------------------------------------------------------------


class TestCrawlDelay:
    """The third brake, beside Retry-After and the token bucket."""

    def a_controller(self, clock: FakeClock) -> PolitenessController:
        return PolitenessController(a_rate_config(), clock=clock)

    def test_a_domain_that_has_never_dispatched_is_not_held(self) -> None:
        """There is nothing to have waited since."""
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        controller.register_crawl_delay(DomainName("example.com"), 10.0)
        assert controller.can_dispatch(DomainName("example.com"))

    def test_a_delay_holds_a_domain_after_a_dispatch(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 10.0)
        controller.reserve_token(domain)
        assert not controller.can_dispatch(domain)

    def test_the_delay_expires(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 10.0)
        controller.reserve_token(domain)
        clock.advance(10)
        assert controller.can_dispatch(domain)

    def test_the_blocking_reason_names_the_crawl_delay(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 10.0)
        controller.reserve_token(domain)
        view = controller.snapshot().view_for(domain)
        assert view is not None
        assert view.blocked
        assert view.crawl_delay_seconds == 10.0

    def test_registering_none_clears_the_delay(self) -> None:
        """A host that removed its line has asked for the ordinary rate back."""
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 10.0)
        controller.reserve_token(domain)
        controller.register_crawl_delay(domain, None)
        assert controller.can_dispatch(domain)
        assert controller.crawl_delay_for(domain) is None

    def test_a_zero_delay_is_no_delay(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 0.0)
        controller.reserve_token(domain)
        assert controller.can_dispatch(domain)

    def test_registering_is_idempotent(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        for _ in range(5):
            controller.register_crawl_delay(domain, 10.0)
        assert controller.crawl_delay_for(domain) == 10.0

    def test_the_wakeup_is_the_latest_constraint_not_the_earliest(self) -> None:
        """Waking at the first to clear would busy-wait against the others."""
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 30.0)
        controller.reserve_token(domain)
        controller.register_retry_after_seconds(domain, 10.0)
        assert controller.next_wakeup() == START + timedelta(seconds=30)

    def test_retry_after_outranks_a_shorter_crawl_delay(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 5.0)
        controller.reserve_token(domain)
        controller.register_retry_after_seconds(domain, 60.0)
        clock.advance(6)
        assert not controller.can_dispatch(domain)
        assert controller.next_wakeup() == START + timedelta(seconds=60)

    def test_a_crawl_delay_survives_a_full_bucket(self) -> None:
        """A generous rate is not permission to ignore what the host asked for."""
        clock = FakeClock(START)
        controller = PolitenessController(a_rate_config(rps=1_000.0), clock=clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 30.0)
        controller.reserve_token(domain)
        clock.advance(1)
        view = controller.snapshot().view_for(domain)
        assert view is not None
        assert view.available_tokens >= 1.0
        assert not controller.can_dispatch(domain)

    def test_a_delayed_domain_is_reported_in_the_snapshot(self) -> None:
        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        controller.register_crawl_delay(domain, 10.0)
        assert controller.snapshot().crawl_delay_domains == (domain,)

    def test_the_gate_denies_with_the_crawl_delay_reason(self) -> None:
        from crawler.core.domain import CrawlPriority
        from crawler.core.models import DispatchCandidate, QueueEntry

        clock = FakeClock(START)
        controller = self.a_controller(clock)
        domain = DomainName("example.com")
        entry = QueueEntry(
            url=URL(f"{ORIGIN}/x"),
            depth=0,
            discovered_at=START,
            priority=CrawlPriority.NORMAL,
        )
        candidate = DispatchCandidate.from_entry(entry, 1)
        controller.register_crawl_delay(domain, 10.0)
        controller.reserve_token(domain)
        decision = controller.evaluate(candidate)
        assert not decision.allowed
        assert decision.reason == REASON_CRAWL_DELAY


# ---------------------------------------------------------------------------
# 7. The crawl — enforcement end to end
# ---------------------------------------------------------------------------


class TestEnforcement:
    """What the crawler actually does with a site's rules."""

    @pytest.mark.asyncio
    async def test_a_disallowed_url_is_never_fetched(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /private")
        web.add(f"{ORIGIN}/start", [f"{ORIGIN}/private/secret", f"{ORIGIN}/public"])
        web.add(f"{ORIGIN}/private/secret").add(f"{ORIGIN}/public")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        await harness.drain()
        fetched = harness.pages_fetched()
        assert f"{ORIGIN}/public" in fetched
        assert f"{ORIGIN}/private/secret" not in fetched

    @pytest.mark.asyncio
    async def test_a_denied_url_reports_the_robots_status(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        outcome = await harness.service.crawl_once()
        assert outcome.status is CrawlStatus.ROBOTS_DENIED
        assert outcome.robots_denied
        assert not outcome.failed
        assert not outcome.fetched
        assert outcome.url == URL(f"{ORIGIN}/start")

    @pytest.mark.asyncio
    async def test_a_denied_url_is_not_an_idle_iteration(self) -> None:
        """The loop should try the next URL immediately, not go to sleep."""
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        assert not (await harness.service.crawl_once()).is_idle

    @pytest.mark.asyncio
    async def test_a_missing_robots_leaves_the_crawl_unchanged(self) -> None:
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/a")
        await harness.drain()
        assert sorted(harness.pages_fetched()) == [f"{ORIGIN}/a", f"{ORIGIN}/b"]

    @pytest.mark.asyncio
    async def test_an_unreachable_robots_stops_the_whole_host(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "", status=503)
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/a")
        await harness.drain()
        assert harness.pages_fetched() == []

    @pytest.mark.asyncio
    async def test_enforcement_off_crawls_a_disallowed_url(self) -> None:
        """The control case: without a policy the rules have no effect."""
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        await harness.drain()
        assert harness.pages_fetched() == [f"{ORIGIN}/start"]
        assert web.robots_requests() == []

    @pytest.mark.asyncio
    async def test_robots_is_fetched_once_across_a_whole_crawl(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "")
        for index in range(10):
            web.add(f"{ORIGIN}/page-{index}", [f"{ORIGIN}/page-{(index + 1) % 10}"])
        harness = Harness(
            web,
            config=a_crawler_config(max_depth=20),
            robots=a_robots_config(),
        )
        await harness.seed(f"{ORIGIN}/page-0")
        await harness.drain()
        assert len(harness.pages_fetched()) == 10
        assert len(web.robots_requests()) == 1

    @pytest.mark.asyncio
    async def test_the_crawl_delay_reaches_politeness(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nCrawl-delay: 30")
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/a")
        await harness.service.crawl_once()
        assert harness.politeness.crawl_delay_for(DomainName("example.com")) == 30.0

    @pytest.mark.asyncio
    async def test_the_crawl_delay_then_paces_dispatch(self) -> None:
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nCrawl-delay: 30")
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/a")
        await harness.service.crawl_once()
        assert (await harness.service.crawl_once()).is_idle
        harness.clock.advance(31)
        assert not (await harness.service.crawl_once()).is_idle

    @pytest.mark.asyncio
    async def test_a_failing_policy_does_not_stop_the_crawl(self) -> None:
        """A defect in an advisory component must not halt the crawler."""

        class BrokenPolicy:
            async def evaluate(self, url: URL) -> RobotsVerdict:
                raise NetworkError("the policy is broken")

        web = FakeWeb().add(f"{ORIGIN}/a")
        harness = Harness(web, robots=None)
        service = CrawlerService(
            harness.scheduler,
            harness.fetcher,
            harness.parser,
            harness.deduplication,
            harness.router,
            a_crawler_config(),
            robots=BrokenPolicy(),
            clock=harness.clock,
        )
        await service.seed(URL(f"{ORIGIN}/a"))
        assert (await service.crawl_once()).status is CrawlStatus.COMPLETED


class TestMetaRobots:
    """``nofollow`` and ``noindex``, consumed from the parser's output."""

    @pytest.mark.asyncio
    async def test_nofollow_withholds_a_pages_links(self) -> None:
        web = FakeWeb()
        web.add(f"{ORIGIN}/start", [f"{ORIGIN}/next"], robots=[RobotsDirective.NOFOLLOW])
        web.add(f"{ORIGIN}/next")
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        await harness.drain()
        assert harness.pages_fetched() == [f"{ORIGIN}/start"]

    @pytest.mark.asyncio
    async def test_nofollow_is_recorded_on_the_outcome(self) -> None:
        web = FakeWeb()
        web.add(
            f"{ORIGIN}/start", [f"{ORIGIN}/a", f"{ORIGIN}/b"], robots=[RobotsDirective.NOFOLLOW]
        )
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        outcome = await harness.service.crawl_once()
        assert outcome.nofollow
        assert outcome.status is CrawlStatus.COMPLETED
        assert outcome.discovered_links == 2
        assert outcome.dropped_links == 2
        assert outcome.accepted_links == 0

    @pytest.mark.asyncio
    async def test_withheld_links_are_not_recorded_as_seen(self) -> None:
        """Or a page linking to them later, without nofollow, could never queue them.

        The same ordering the depth limit already relies on: filter before the
        filter is asked, so it stays a record of what the crawler took on.
        """
        web = FakeWeb()
        web.add(f"{ORIGIN}/start", [f"{ORIGIN}/shared"], robots=[RobotsDirective.NOFOLLOW])
        web.add(f"{ORIGIN}/other", [f"{ORIGIN}/shared"])
        web.add(f"{ORIGIN}/shared")
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start", f"{ORIGIN}/other")
        await harness.drain()
        assert f"{ORIGIN}/shared" in harness.pages_fetched()

    @pytest.mark.asyncio
    async def test_a_following_page_is_unaffected(self) -> None:
        web = FakeWeb()
        web.add(f"{ORIGIN}/start", [f"{ORIGIN}/next"], robots=[RobotsDirective.FOLLOW])
        web.add(f"{ORIGIN}/next")
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        await harness.drain()
        assert sorted(harness.pages_fetched()) == [f"{ORIGIN}/next", f"{ORIGIN}/start"]

    @pytest.mark.asyncio
    async def test_noindex_is_recorded_and_changes_nothing(self) -> None:
        """This crawler maintains no index, so there is nothing to exclude from."""
        web = FakeWeb()
        web.add(f"{ORIGIN}/start", [f"{ORIGIN}/next"], robots=[RobotsDirective.NOINDEX])
        web.add(f"{ORIGIN}/next")
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        outcome = await harness.service.crawl_once()
        assert outcome.noindex
        assert not outcome.nofollow
        assert outcome.routed_links == 1

    @pytest.mark.asyncio
    async def test_noindex_and_nofollow_together(self) -> None:
        web = FakeWeb()
        web.add(
            f"{ORIGIN}/start",
            [f"{ORIGIN}/next"],
            robots=[RobotsDirective.NOINDEX, RobotsDirective.NOFOLLOW],
        )
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        outcome = await harness.service.crawl_once()
        assert outcome.noindex and outcome.nofollow
        assert outcome.routed_links == 0

    @pytest.mark.asyncio
    async def test_the_crawl_loop_counts_directives(self) -> None:
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb()
        web.add(
            f"{ORIGIN}/start",
            [f"{ORIGIN}/next"],
            robots=[RobotsDirective.NOFOLLOW, RobotsDirective.NOINDEX],
        )
        harness = Harness(web, robots=None)
        await harness.seed(f"{ORIGIN}/start")
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)
        await loop.run_once()
        progress = loop.progress()
        assert progress.pages_nofollow == 1
        assert progress.pages_noindex == 1

    @pytest.mark.asyncio
    async def test_the_crawl_loop_counts_robots_denials_apart_from_failures(self) -> None:
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)
        await loop.run_once()
        progress = loop.progress()
        assert progress.pages_robots_denied == 1
        assert progress.pages_failed == 0
        assert progress.pages_fetched == 0


# ---------------------------------------------------------------------------
# 8. Architecture — the boundaries this milestone must not have moved
# ---------------------------------------------------------------------------


class TestArchitecture:
    """Guards. Each one fails the build if a boundary is crossed later."""

    def test_the_parser_never_imports_the_robots_policy(self) -> None:
        """It records `noindex` and `nofollow`; deciding is not its business."""
        import inspect

        from crawler.infrastructure.http import parser

        source = inspect.getsource(parser)
        assert "RobotsPolicy" not in source
        assert "robots.txt" not in source

    def test_the_parser_module_holds_no_crawl_policy(self) -> None:
        import inspect

        from crawler.infrastructure.http import parser

        source = inspect.getsource(parser)
        for forbidden in ("Disallow", "Crawl-delay", "crawl_delay", "allows("):
            assert forbidden not in source, f"the parser names {forbidden!r}"

    def test_the_application_layer_never_parses_robots(self) -> None:
        """Parsing is extraction and lives in infrastructure, behind the port."""
        from pathlib import Path

        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            for forbidden in ("RobotsTxtParser", "RobotsMatcher", "robots.txt\n", "Disallow"):
                assert forbidden not in source, f"{path.name} names {forbidden!r}"

    def test_the_core_never_imports_the_robots_adapter(self) -> None:
        """The port may be defined in core; the adapter may never be imported by it."""
        from pathlib import Path

        import crawler.core as core

        root = Path(core.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            for forbidden in ("from crawler.infrastructure", "import crawler.infrastructure"):
                assert forbidden not in source, f"{path.name} imports infrastructure"

    def test_only_the_crawler_service_consults_the_policy(self) -> None:
        """One enforcement point, and a guard that keeps it that way."""
        from pathlib import Path

        import crawler.application as application

        root = Path(application.__file__).parent
        consulting = [
            path.name
            for path in root.rglob("*.py")
            if "robots.evaluate" in path.read_text(encoding="utf-8").replace("self._", "robots.")
        ]
        assert consulting == ["crawler_service.py"]

    def test_the_scheduler_knows_nothing_about_robots(self) -> None:
        """The check must stay outside the inspect-to-consume window."""
        import inspect

        from crawler.application.services import scheduler_service

        assert "robots" not in inspect.getsource(scheduler_service).lower()

    def test_the_dispatch_gate_port_stayed_synchronous(self) -> None:
        """An awaiting gate would open the window between peek and take."""
        import inspect

        from crawler.core.interfaces import dispatch_gate

        assert "async def" not in inspect.getsource(dispatch_gate)

    def test_the_frontier_knows_nothing_about_robots(self) -> None:
        import inspect

        from crawler.core.interfaces import frontier

        assert "robots" not in inspect.getsource(frontier).lower()

    def test_the_robots_module_holds_no_scheduling(self) -> None:
        """It decides whether, never when."""
        import inspect

        from crawler.infrastructure.http import robots

        source = inspect.getsource(robots)
        for forbidden in ("sleep", "Frontier", "PolitenessController", "TokenBucket"):
            assert forbidden not in source, f"the robots adapter names {forbidden!r}"

    def test_the_port_exposes_exactly_one_question(self) -> None:
        from crawler.core.interfaces import RobotsPolicy

        methods = [name for name in vars(RobotsPolicy) if not name.startswith("_")]
        assert methods == ["evaluate"]

    def test_the_caching_policy_satisfies_the_port(self) -> None:
        from crawler.core.interfaces import RobotsPolicy

        policy: RobotsPolicy = a_policy(FakeWeb())
        assert policy is not None

    def test_the_politeness_controller_satisfies_the_crawl_delay_sink(self) -> None:
        from crawler.core.interfaces import CrawlDelaySink

        sink: CrawlDelaySink = PolitenessController(a_rate_config(), clock=FakeClock(START))
        assert sink is not None

    def test_no_new_dependency_direction_was_introduced(self) -> None:
        """Infrastructure may name ports; ports may not name infrastructure."""
        import inspect

        from crawler.core.interfaces import robots as port

        source = inspect.getsource(port)
        assert "crawler.infrastructure" not in source
