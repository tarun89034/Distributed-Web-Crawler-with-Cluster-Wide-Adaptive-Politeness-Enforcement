"""Milestone 20 — Canonical URL Handling.

Five groups: the policy in isolation, the verdict it returns, the crawl end to
end, the security property the whole feature exists to hold, and the
boundaries that must keep being true.

The policy under test is always the production class — it has nothing to
configure and no collaborators, so there is nothing a fixture could usefully
stand in for. What is substituted is only what the crawl-loop suite already
substitutes: the network and the store beneath the seen-URL filter.

**The group that matters is the fourth.** A canonical claim is
attacker-controlled page content, and the reason this capability was built
last is that the obvious implementation lets one page bar arbitrary URLs from
the crawl permanently. Those tests state the property in the attacker's terms
rather than the implementation's.
"""

import ast
import inspect
from pathlib import Path

import pytest

from crawler.core.config import CanonicalConfig
from crawler.core.domain import CanonicalOutcome, CrawlStatus, RobotsDirective
from crawler.core.events import CanonicalHonoured, CanonicalRejected
from crawler.core.exceptions import ValidationError
from crawler.core.interfaces import CanonicalPolicy
from crawler.core.models import (
    REASON_CROSS_HOST,
    REASON_SAME_HOST,
    REASON_SELF,
    CanonicalVerdict,
)
from crawler.core.value_objects import URL, NodeID
from crawler.infrastructure.http import SameHostCanonicalPolicy
from tests.crawl_support import FakeWeb, Harness, a_crawler_config

PAGE = "https://example.com/a"


def a_policy() -> SameHostCanonicalPolicy:
    """Return the production policy. There is nothing to configure."""
    return SameHostCanonicalPolicy()


def verdict_for(source: str, declared: str) -> CanonicalVerdict:
    """Return the verdict for one claim, spelled as two strings."""
    return a_policy().evaluate(source_url=URL(source), declared_url=URL(declared))


# ---------------------------------------------------------------------------
# 1. The policy — every branch, exhaustively, with no fixture
# ---------------------------------------------------------------------------


class TestSelfReference:
    """A page naming itself asks for nothing, and gets it."""

    def test_an_identical_url_is_self_referential(self) -> None:
        verdict = verdict_for(PAGE, PAGE)
        assert verdict.outcome is CanonicalOutcome.SELF_REFERENTIAL
        assert verdict.reason == REASON_SELF
        assert not verdict.honoured
        assert not verdict.rejected

    def test_self_reference_yields_no_url_to_place(self) -> None:
        assert verdict_for(PAGE, PAGE).canonical_url is None

    @pytest.mark.parametrize(
        "declared",
        [
            "https://EXAMPLE.com/a",  # host case
            "HTTPS://example.com/a",  # scheme case
            "https://example.com:443/a",  # default port
            "https://example.com/a#section",  # fragment
        ],
    )
    def test_normalisation_decides_sameness_not_string_equality(self, declared: str) -> None:
        """Each of these *is* the page, spelled differently.

        Missing any one would publish an event and place a URL for a page that
        declared nothing but itself — which is most of the web, so the noise
        would be considerable and the extra work real.
        """
        assert verdict_for(PAGE, declared).outcome is CanonicalOutcome.SELF_REFERENTIAL


class TestSameHost:
    """A claim about the host's own URLs is believed."""

    def test_a_different_path_on_the_same_host_is_honoured(self) -> None:
        verdict = verdict_for(PAGE, "https://example.com/canonical")
        assert verdict.outcome is CanonicalOutcome.HONOURED
        assert verdict.reason == REASON_SAME_HOST
        assert verdict.honoured
        assert verdict.canonical_url == URL("https://example.com/canonical")

    def test_a_different_query_on_the_same_host_is_honoured(self) -> None:
        """The commonest honest use: shedding tracking parameters."""
        verdict = verdict_for("https://example.com/a?utm_source=x", "https://example.com/a")
        assert verdict.honoured

    def test_the_scheme_may_differ(self) -> None:
        """A site migrating to TLS is the commonest non-self claim there is.

        Requiring a full origin match would refuse it, and refuse it for no
        safety: ownership and politeness both key on the host, so an
        ``http``/``https`` pair is one host either way.
        """
        assert verdict_for("http://example.com/a", "https://example.com/b").honoured

    def test_a_non_default_port_may_differ(self) -> None:
        assert verdict_for("https://example.com:8443/a", "https://example.com/b").honoured


class TestCrossHost:
    """The security boundary. Every one of these must be refused."""

    @pytest.mark.parametrize(
        "declared",
        [
            "https://evil.example/victim",
            "https://example.org/a",  # a different TLD on the same label
            "https://sub.example.com/a",  # a subdomain is a different host
            "https://example.com.evil.example/a",  # the classic suffix trick
            "http://example.com.",  # trailing-dot FQDN
        ],
    )
    def test_a_foreign_host_is_rejected(self, declared: str) -> None:
        verdict = verdict_for(PAGE, declared)
        assert verdict.outcome is CanonicalOutcome.REJECTED
        assert verdict.reason == REASON_CROSS_HOST
        assert verdict.rejected
        assert not verdict.honoured

    def test_a_rejection_yields_no_url_to_place(self) -> None:
        assert verdict_for(PAGE, "https://evil.example/victim").canonical_url is None

    def test_a_rejection_still_records_what_was_claimed(self) -> None:
        """A counter alone cannot tell an operator what a host is claiming."""
        verdict = verdict_for(PAGE, "https://evil.example/victim")
        assert verdict.declared_url == URL("https://evil.example/victim")
        assert verdict.source_url == URL(PAGE)

    def test_a_parent_domain_is_still_a_different_host(self) -> None:
        """No public-suffix list, and none wanted: refusing to guess is safe."""
        assert verdict_for("https://sub.example.com/a", "https://example.com/a").rejected


class TestUnusualHosts:
    """Hosts that are legal, unusual, and must still be compared correctly."""

    def test_punycode_hosts_compare_as_written(self) -> None:
        source = "https://xn--bcher-kva.example/a"
        assert verdict_for(source, "https://xn--bcher-kva.example/b").honoured
        assert verdict_for(source, "https://xn--bcher-kvb.example/b").rejected

    def test_an_ipv4_host_compares_like_any_other(self) -> None:
        assert verdict_for("https://192.0.2.1/a", "https://192.0.2.1/b").honoured
        assert verdict_for("https://192.0.2.1/a", "https://192.0.2.2/b").rejected

    def test_userinfo_does_not_make_a_host_foreign(self) -> None:
        """Credentials sit before the host and say nothing about which it is."""
        assert verdict_for("https://user:pw@example.com/a", "https://example.com/b").honoured

    def test_userinfo_cannot_smuggle_a_host(self) -> None:
        """`https://example.com@evil.example/` is served by `evil.example`."""
        assert verdict_for(PAGE, "https://example.com@evil.example/x").rejected

    def test_a_url_that_cannot_be_normalised_is_refused_loudly(self) -> None:
        """A malformed port is a `ValidationError`, not a silent honouring.

        Reaching this from the crawl would need a parser that emitted an
        unnormalisable ``URL``, which it does not — but a policy that answered
        "honoured" for input it could not parse would be the wrong failure
        mode to leave available.
        """
        with pytest.raises(ValidationError):
            verdict_for(PAGE, "https://example.com:notaport/a")


class TestPolicyIsPure:
    """No state, no I/O, no clock. The property that makes the rule auditable."""

    def test_repeated_evaluation_is_identical(self) -> None:
        first = verdict_for(PAGE, "https://example.com/b")
        second = verdict_for(PAGE, "https://example.com/b")
        assert first == second

    def test_two_instances_are_indistinguishable(self) -> None:
        args = {"source_url": URL(PAGE), "declared_url": URL("https://evil.example/x")}
        assert SameHostCanonicalPolicy().evaluate(**args) == a_policy().evaluate(**args)

    def test_an_earlier_claim_cannot_influence_a_later_one(self) -> None:
        """No cache means no cache to poison."""
        policy = a_policy()
        policy.evaluate(source_url=URL(PAGE), declared_url=URL("https://evil.example/victim"))
        later = policy.evaluate(
            source_url=URL("https://evil.example/x"),
            declared_url=URL("https://evil.example/victim"),
        )
        assert later.honoured

    def test_the_policy_holds_no_instance_state(self) -> None:
        assert SameHostCanonicalPolicy.__slots__ == ()


# ---------------------------------------------------------------------------
# 2. The verdict model
# ---------------------------------------------------------------------------


class TestVerdict:
    """The record of a decision, which nothing reads back to make another."""

    def test_it_is_immutable(self) -> None:
        verdict = verdict_for(PAGE, "https://example.com/b")
        with pytest.raises(AttributeError):
            verdict.outcome = CanonicalOutcome.REJECTED  # type: ignore[misc]

    def test_honoured_and_outcome_cannot_disagree(self) -> None:
        """`honoured` is derived, so there is no flag to set wrongly."""
        for verdict in (
            CanonicalVerdict.honour(
                source_url=URL(PAGE), declared_url=URL("https://example.com/b")
            ),
            CanonicalVerdict.reject(
                source_url=URL(PAGE), declared_url=URL("https://evil.example/")
            ),
            CanonicalVerdict.self_referential(source_url=URL(PAGE), declared_url=URL(PAGE)),
        ):
            assert verdict.honoured == (verdict.outcome is CanonicalOutcome.HONOURED)
            assert verdict.rejected == (verdict.outcome is CanonicalOutcome.REJECTED)

    def test_only_an_honoured_verdict_offers_a_url(self) -> None:
        assert (
            CanonicalVerdict.honour(
                source_url=URL(PAGE), declared_url=URL("https://example.com/b")
            ).canonical_url
            is not None
        )
        assert (
            CanonicalVerdict.reject(
                source_url=URL(PAGE), declared_url=URL("https://evil.example/")
            ).canonical_url
            is None
        )


# ---------------------------------------------------------------------------
# 3. The crawl — a claim entering the pipeline, or not
# ---------------------------------------------------------------------------


class TestCrawlIntegration:
    """The claim goes through the same pipeline every discovered link does."""

    async def test_an_honoured_claim_is_crawled(self) -> None:
        web = FakeWeb().add(PAGE, canonical="https://example.com/canonical")
        web.add("https://example.com/canonical")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert "https://example.com/canonical" in fetched

    async def test_the_outcome_reports_the_claim(self) -> None:
        web = FakeWeb().add(PAGE, canonical="https://example.com/canonical")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_url == URL("https://example.com/canonical")
        assert outcome.canonical_outcome is CanonicalOutcome.HONOURED
        assert outcome.canonical_placed

    async def test_the_claim_does_not_inflate_the_link_counts(self) -> None:
        """The parser found the links; it did not find this.

        `discovered >= accepted >= routed + forwarded` is what the counters
        promise, and folding a canonical into `accepted` would break it.
        """
        web = FakeWeb().add(PAGE, ["https://example.com/x"], canonical="https://example.com/c")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.discovered_links == 1
        assert outcome.accepted_links == 1
        assert outcome.accepted_links <= outcome.discovered_links

    async def test_a_claim_naming_a_url_already_seen_places_nothing(self) -> None:
        """Believed, and there was nothing to do about it. Not a failure."""
        web = FakeWeb().add(PAGE, ["https://example.com/c"]).add("https://example.com/c")
        web.add("https://example.com/b", canonical="https://example.com/c")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        await harness.drain()
        await harness.seed("https://example.com/b")
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_outcome is CanonicalOutcome.HONOURED
        assert not outcome.canonical_placed
        assert outcome.status is CrawlStatus.COMPLETED

    async def test_a_self_referential_claim_does_nothing_at_all(self) -> None:
        web = FakeWeb().add(PAGE, canonical=PAGE)
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_outcome is CanonicalOutcome.SELF_REFERENTIAL
        assert not outcome.canonical_placed
        assert harness.pages_fetched() == [PAGE]

    async def test_a_disabled_policy_records_the_claim_and_acts_on_nothing(self) -> None:
        """`CRAWLER_CANONICAL_ENABLED=false`, which is the pre-milestone crawler."""
        web = FakeWeb().add(PAGE, canonical="https://example.com/canonical")
        web.add("https://example.com/canonical")
        harness = Harness(web, canonical=False)

        await harness.seed(PAGE)
        fetched = await harness.drain()
        outcome = await harness.service.crawl_once()

        assert fetched == [PAGE]
        assert outcome.canonical_outcome is None
        assert outcome.canonical_url is None

    async def test_a_page_with_no_claim_reports_none(self) -> None:
        harness = Harness(FakeWeb().add(PAGE), canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_url is None
        assert outcome.canonical_outcome is None


class TestNofollowInteraction:
    """A page that asked for none of its references to be taken up."""

    async def test_nofollow_withholds_the_canonical_too(self) -> None:
        web = FakeWeb().add(
            PAGE,
            ["https://example.com/x"],
            robots=[RobotsDirective.NOFOLLOW],
            canonical="https://example.com/canonical",
        )
        web.add("https://example.com/canonical")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert fetched == [PAGE]

    async def test_nofollow_leaves_the_claim_unevaluated(self) -> None:
        """Not evaluated rather than evaluated-and-discarded.

        The difference is visible: a rejected claim publishes an event, and a
        `nofollow` page that happened to name a foreign host must not.
        """
        web = FakeWeb().add(
            PAGE,
            robots=[RobotsDirective.NOFOLLOW],
            canonical="https://evil.example/victim",
        )
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_outcome is None
        assert outcome.canonical_url is None


class TestCycles:
    """Two pages naming each other, which must terminate."""

    async def test_a_two_page_cycle_terminates(self) -> None:
        web = FakeWeb()
        web.add(PAGE, canonical="https://example.com/b")
        web.add("https://example.com/b", canonical=PAGE)
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert sorted(fetched) == [PAGE, "https://example.com/b"]

    async def test_a_page_naming_itself_through_a_chain_terminates(self) -> None:
        """A → B → C → A. Claims are never chased, so this is three fetches."""
        web = FakeWeb()
        web.add(PAGE, canonical="https://example.com/b")
        web.add("https://example.com/b", canonical="https://example.com/c")
        web.add("https://example.com/c", canonical=PAGE)
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert len(fetched) == 3

    async def test_the_canonical_passes_through_deduplication(self) -> None:
        """The property the two tests above rest on, asserted directly."""
        web = FakeWeb().add(PAGE, canonical="https://example.com/c").add("https://example.com/c")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        await harness.drain()

        assert "https://example.com/c" in harness.repository.seen


class TestEvents:
    """What the stream says about a claim."""

    async def test_an_honoured_claim_publishes(self) -> None:
        recorder = _Recorder()
        web = FakeWeb().add(PAGE, canonical="https://example.com/c").add("https://example.com/c")
        harness = Harness(web, canonical=True, events=recorder)

        await harness.seed(PAGE)
        await harness.service.crawl_once()

        published = recorder.of_type(CanonicalHonoured)
        assert len(published) == 1
        assert published[0].source_url == URL(PAGE)
        assert published[0].canonical_url == URL("https://example.com/c")

    async def test_a_rejected_claim_publishes(self) -> None:
        recorder = _Recorder()
        web = FakeWeb().add(PAGE, canonical="https://evil.example/victim")
        harness = Harness(web, canonical=True, events=recorder)

        await harness.seed(PAGE)
        await harness.service.crawl_once()

        published = recorder.of_type(CanonicalRejected)
        assert len(published) == 1
        assert published[0].declared_url == URL("https://evil.example/victim")
        assert published[0].reason == REASON_CROSS_HOST

    async def test_a_self_referential_claim_publishes_nothing(self) -> None:
        """Most pages that carry the tag declare themselves.

        An event each would cost the stream its signal for the sake of
        reporting that nothing happened.
        """
        recorder = _Recorder()
        harness = Harness(FakeWeb().add(PAGE, canonical=PAGE), canonical=True, events=recorder)

        await harness.seed(PAGE)
        await harness.service.crawl_once()

        assert recorder.of_type(CanonicalHonoured) == []
        assert recorder.of_type(CanonicalRejected) == []


class TestProgressCounters:
    """What the metrics read."""

    async def test_the_three_outcomes_are_counted_apart(self) -> None:
        from crawler.core.models import CrawlProgress
        from crawler.infrastructure.scheduling import CrawlLoop

        web = FakeWeb()
        # One of each, and one that separates "believed" from "queued": /d
        # names a URL /a has already put in the frontier.
        web.add(PAGE, canonical="https://example.com/c")
        web.add("https://example.com/c", canonical="https://example.com/c")
        web.add("https://example.com/b", canonical="https://evil.example/victim")
        web.add("https://example.com/d", canonical="https://example.com/c")
        harness = Harness(web, canonical=True)
        loop = CrawlLoop(harness.service.crawl_once, concurrency=1, clock=harness.clock)

        await harness.seed(PAGE, "https://example.com/b", "https://example.com/d")
        for _ in range(10):
            await loop.run_once()

        progress: CrawlProgress = loop.progress()
        assert progress.canonical_honoured == 2, "/a and /d both named a same-host URL"
        assert progress.canonical_placed == 1, "only /a's claim queued anything"
        assert progress.canonical_rejected == 1
        assert progress.canonical_self == 1


class TestDepthLimit:
    """A canonical claim obeys `max_depth`, exactly as a discovered link does.

    Found in the final release review, and it was a real hole rather than a
    theoretical one: the claim was placed at `depth + 1` with no check, so
    each fetched page's claim was placed unchecked in turn and a chain of
    pages naming one another walked past any configured depth. An operator
    who set `CRAWLER_MAX_DEPTH` to bound a crawl did not get a bounded crawl,
    and the site being crawled decided how far the crawler went.
    """

    async def test_ordinary_links_obey_the_depth_limit(self) -> None:
        """The control. If this ever fails, the comparison below means nothing."""
        web = FakeWeb()
        web.add(PAGE, ["https://example.com/child"])
        web.add("https://example.com/child")
        harness = Harness(web, config=a_crawler_config(max_depth=0), canonical=True)

        await harness.seed(PAGE)

        assert await harness.drain() == [PAGE]

    async def test_a_canonical_obeys_the_same_depth_limit(self) -> None:
        """The property this group exists for, stated beside its control."""
        web = FakeWeb()
        web.add(PAGE, canonical="https://example.com/canonical")
        web.add("https://example.com/canonical")
        harness = Harness(web, config=a_crawler_config(max_depth=0), canonical=True)

        await harness.seed(PAGE)

        assert await harness.drain() == [PAGE]

    async def test_a_link_and_a_canonical_are_cut_off_at_the_same_depth(self) -> None:
        """Not merely bounded — bounded *identically*.

        A canonical placed one level shallower or deeper than a link from the
        same page would be a second depth rule, and two rules drift.
        """
        for max_depth in (0, 1, 2):
            links = FakeWeb()
            canonicals = FakeWeb()
            for index in range(6):
                following = f"https://example.com/p{index + 1}"
                links.add(f"https://example.com/p{index}", [following])
                canonicals.add(f"https://example.com/p{index}", canonical=following)
            links.add("https://example.com/p6")
            canonicals.add("https://example.com/p6")

            via_links = Harness(links, config=a_crawler_config(max_depth=max_depth))
            await via_links.seed("https://example.com/p0")
            through_links = await via_links.drain()

            via_canonical = Harness(
                canonicals, config=a_crawler_config(max_depth=max_depth), canonical=True
            )
            await via_canonical.seed("https://example.com/p0")
            through_canonical = await via_canonical.drain()

            assert len(through_canonical) == len(through_links) == max_depth + 1, (
                f"max_depth={max_depth}: links reached {len(through_links)}, "
                f"canonicals reached {len(through_canonical)}"
            )

    async def test_a_canonical_chain_cannot_walk_past_the_limit(self) -> None:
        """The bypass, stated as the crawl it enabled.

        Each page names the next as its canonical. Unbounded before the fix:
        `max_depth=2` fetched all thirteen pages.
        """
        web = FakeWeb()
        for index in range(12):
            web.add(
                f"https://example.com/p{index}",
                canonical=f"https://example.com/p{index + 1}",
            )
        web.add("https://example.com/p12")
        harness = Harness(web, config=a_crawler_config(max_depth=2), canonical=True)

        await harness.seed("https://example.com/p0")
        fetched = await harness.drain()

        assert len(fetched) == 3, f"canonical chain escaped max_depth=2: {fetched}"

    async def test_the_outcome_reports_a_claim_it_did_not_place(self) -> None:
        """Refused for depth is still a claim that was made and believed.

        The distinction matters to anyone reading the counters: this is not a
        rejection, and counting it as one would make the security counter say
        something about depth.
        """
        web = FakeWeb().add(PAGE, canonical="https://example.com/canonical")
        harness = Harness(web, config=a_crawler_config(max_depth=0), canonical=True)

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_outcome is CanonicalOutcome.HONOURED
        assert not outcome.canonical_placed

    def test_the_depth_rule_is_the_one_the_links_use(self) -> None:
        """A guard: one function decides, so the two cannot drift apart."""
        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        assert source.count("_within_depth") >= 3, (
            "the canonical placement must call the same _within_depth the links do"
        )


class TestMalformedClaims:
    """A claim the policy cannot judge costs the claim and nothing else.

    The declared URL is page content — the one input to the crawl orchestrator
    an attacker writes. A malformed one that ended the iteration would hand
    any site a way to stop its own pages being crawled, and the page has
    already been fetched by the time the claim is looked at.
    """

    async def test_an_unjudgeable_claim_does_not_end_the_iteration(self) -> None:
        harness = _harness_with_bad_policy()

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.COMPLETED
        assert outcome.canonical_outcome is None

    async def test_the_pages_links_are_still_placed(self) -> None:
        """The claim is lost; the page's actual discoveries are not."""
        harness = _harness_with_bad_policy()

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert "https://example.com/x" in fetched

    async def test_the_crawl_continues_across_several_bad_claims(self) -> None:
        web = FakeWeb()
        for index in range(5):
            web.add(f"https://example.com/p{index}", [f"https://example.com/p{index + 1}"])
        web.add("https://example.com/p5")
        harness = Harness(web, canonical=_ExplodingPolicy())

        await harness.seed("https://example.com/p0")

        assert len(await harness.drain()) == 6


# ---------------------------------------------------------------------------
# 4. The security property — stated in the attacker's terms
# ---------------------------------------------------------------------------


class TestDeduplicationPoisoning:
    """The threat the whole capability is shaped around.

    If a declared canonical became the deduplication key, one page could
    record an arbitrary URL as seen. The seen-URL filter is a Bloom filter,
    shared across the cluster, and it cannot delete — so the bar would be
    permanent. These tests assert it cannot happen.
    """

    async def test_a_page_cannot_record_a_foreign_url_as_seen(self) -> None:
        victim = URL("https://victim.example/important")
        web = FakeWeb().add(PAGE, canonical="https://victim.example/important")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        await harness.drain()

        assert victim.value not in harness.repository.seen

    async def test_a_foreign_url_stays_crawlable_afterwards(self) -> None:
        """The property that actually matters, stated as the crawl's outcome."""
        victim = "https://victim.example/important"
        web = FakeWeb().add(PAGE, canonical=victim).add(victim)
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        await harness.drain()
        await harness.seed(victim)
        await harness.drain()

        assert victim in harness.pages_fetched()

    async def test_a_hostile_page_fetches_nothing_of_the_victim(self) -> None:
        web = FakeWeb().add(PAGE, canonical="https://victim.example/important")
        web.add("https://victim.example/important")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        fetched = await harness.drain()

        assert fetched == [PAGE]

    async def test_the_claiming_page_is_still_recorded_as_seen(self) -> None:
        """A rejection refuses the claim, not the page that made it."""
        web = FakeWeb().add(PAGE, canonical="https://evil.example/x")
        harness = Harness(web, canonical=True)

        await harness.seed(PAGE)
        await harness.drain()

        assert PAGE in harness.repository.seen

    async def test_many_hostile_claims_bar_nothing(self) -> None:
        """One page, one claim; a hundred pages still bar nothing."""
        web = FakeWeb()
        for index in range(20):
            web.add(f"https://evil.example/{index}", canonical=f"https://victim.example/{index}")
        harness = Harness(web, canonical=True)

        await harness.seed(*[f"https://evil.example/{index}" for index in range(20)])
        await harness.drain()

        assert not [url for url in harness.repository.seen if URL(url).host == "victim.example"]


class TestOwnershipIsUnaffected:
    """A claim cannot move work onto a node that does not own it."""

    async def test_an_honoured_claim_is_never_forwarded(self) -> None:
        """A consequence of the rule rather than an assumption.

        Same host means the same `DomainName`, which means the same ring
        position, which means the node that fetched the page owns the claim.
        """
        web = FakeWeb().add(PAGE, canonical="https://example.com/c").add("https://example.com/c")
        harness = Harness(web, canonical=True, peers=[_PEER])

        await harness.seed(PAGE)
        outcome = await harness.service.crawl_once()

        assert outcome.canonical_placed
        assert outcome.forwarded_links == 0
        assert harness.transport.sent == []

    async def test_a_cross_host_claim_forwards_nothing(self) -> None:
        """The refusal happens before routing is ever asked."""
        web = FakeWeb().add(PAGE, canonical="https://elsewhere.example/x")
        harness = Harness(web, canonical=True, peers=[_PEER])

        await harness.seed(PAGE)
        await harness.drain()

        assert harness.transport.sent == []


# ---------------------------------------------------------------------------
# 5. Architecture — the boundaries this milestone must not have moved
# ---------------------------------------------------------------------------


class TestArchitecture:
    """Guards. Each one fails the build if a boundary is crossed later."""

    def test_the_crawler_service_compares_no_hosts(self) -> None:
        """The rule lives in one place, and a guard keeps it there."""
        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        for forbidden in (".host", "netloc", "hostname"):
            assert forbidden not in source, f"the crawler service reads {forbidden!r}"

    def test_the_crawler_service_names_no_canonical_rule(self) -> None:
        from crawler.application.services import crawler_service

        source = _executable_source(Path(crawler_service.__file__))
        for forbidden in ("same_host", "cross_host", "SameHost"):
            assert forbidden not in source, f"the crawler service names {forbidden!r}"

    def test_the_parser_never_imports_the_canonical_policy(self) -> None:
        """It extracts the tag; deciding is not its business."""
        from crawler.infrastructure.http import parser

        source = inspect.getsource(parser)
        for forbidden in ("CanonicalPolicy", "CanonicalVerdict", "SameHostCanonicalPolicy"):
            assert forbidden not in source, f"the parser names {forbidden!r}"

    def test_the_application_layer_holds_no_canonical_rule(self) -> None:
        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = _executable_source(path)
            assert "SameHostCanonicalPolicy" not in source, f"{path.name} names the adapter"

    def test_only_the_crawler_service_consults_the_policy(self) -> None:
        import crawler.application as application

        root = Path(application.__file__).parent
        consulting = [
            path.name
            for path in root.rglob("*.py")
            if "canonical.evaluate" in path.read_text(encoding="utf-8").replace("self._", "")
        ]
        assert consulting == ["crawler_service.py"]

    def test_the_core_never_imports_the_canonical_adapter(self) -> None:
        import crawler.core as core

        root = Path(core.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            assert "SameHostCanonicalPolicy" not in source, f"{path.name} names the adapter"

    def test_the_port_is_synchronous(self) -> None:
        """Pure means there is nothing to await, and a suspension point here
        would sit on the crawl path for no reason at all."""
        assert not inspect.iscoroutinefunction(CanonicalPolicy.evaluate)
        assert not inspect.iscoroutinefunction(SameHostCanonicalPolicy.evaluate)

    def test_the_adapter_satisfies_the_port(self) -> None:
        policy: CanonicalPolicy = SameHostCanonicalPolicy()
        assert isinstance(
            policy.evaluate(source_url=URL(PAGE), declared_url=URL(PAGE)), CanonicalVerdict
        )

    def test_the_scheduler_knows_nothing_about_canonical_urls(self) -> None:
        from crawler.application.services import scheduler_service

        source = _executable_source(Path(scheduler_service.__file__))
        assert "canonical" not in source.lower()

    def test_the_boundary_has_no_configuration(self) -> None:
        """One setting, and it is on/off. A dial that relaxed the rule would
        be a security boundary with a bypass."""
        assert set(CanonicalConfig.__dataclass_fields__) == {"enabled"}

    def test_the_policy_module_is_short_enough_to_read(self) -> None:
        """Not a style rule. The security property should be checkable by
        reading one screen, and a module that grew past that has acquired
        something a reader must now establish first."""
        from crawler.infrastructure.http import canonical_policy

        source = _executable_source(Path(canonical_policy.__file__))
        statements = [line for line in source.splitlines() if line.strip()]
        assert len(statements) < 40, "the canonical policy has grown; re-read it as a whole"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


#: A peer, for the tests that need somewhere a URL could have been forwarded.
_PEER = NodeID("node-peer")


class _ExplodingPolicy:
    """A `CanonicalPolicy` that cannot judge anything.

    Stands in for a `Parser` implementation that emits a URL the policy
    refuses to normalise. The shipped parser never does — it normalises and
    drops what will not — but `Parser` is a public port and its contract does
    not require that, so the containment must not depend on the
    implementation behind the port.
    """

    __slots__ = ()

    def evaluate(self, *, source_url: URL, declared_url: URL) -> CanonicalVerdict:
        raise ValidationError(f"cannot judge {declared_url.value}")


def _harness_with_bad_policy() -> Harness:
    """Return a harness whose canonical policy raises on every claim."""
    web = FakeWeb().add(PAGE, ["https://example.com/x"], canonical="https://example.com/c")
    web.add("https://example.com/x")
    return Harness(web, canonical=_ExplodingPolicy())


class _Recorder:
    """Collects published events. Satisfies `EventPublisher` structurally."""

    __slots__ = ("events",)

    def __init__(self) -> None:
        self.events: list[object] = []

    def publish(self, event: object) -> None:
        self.events.append(event)

    def of_type[T](self, kind: type[T]) -> list[T]:
        """Return every published event of ``kind``, in order."""
        return [event for event in self.events if isinstance(event, kind)]


def _executable_source(path: Path) -> str:
    """Return ``path``'s code with every docstring and comment removed.

    A guard that greps raw source cannot tell a rule from a sentence
    explaining why the rule is elsewhere, and these files are full of the
    latter. Re-emitting the parsed tree drops comments, and stripping the
    leading string-literal statements drops docstrings.
    """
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
