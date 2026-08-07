# Session Handoff — Milestone 20

Written for the next session. Read `docs/CURRENT_PROJECT_STATE.md` first for
where the project stands; this document covers only what milestone 20 did and
what must not be broken afterwards. It replaces `SESSION_HANDOFF_M19.md`.

**This was the final implementation milestone.** The crawler is feature
complete at v1.1.0 and no roadmap items remain. What follows is written for
someone maintaining or extending the project rather than continuing it.

## 1. Milestone Summary

Two halves, both required.

**Canonical URL handling** — the last crawler capability, deferred four times
because it needed a threat model before it needed code. `<link rel="canonical">`
is the one input to the crawler that is wholly attacker-controlled and asks to
be believed, and the obvious implementation is a denial-of-crawl
vulnerability. See §2.

**Repository finalization** — a full documentation reconciliation, a
repository and dependency review, four new checks in `check_docs.py`, three
generated/authored final documents, and two test-suite fixes. The
reconciliation found more than expected. See §4.

## 2. The Threat Model, and the Rule It Produced

The natural implementation of canonical handling is to treat the declared URL
as the deduplication key for the page just fetched. That hands any page on the
internet the ability to record an **arbitrary** URL as seen. The seen-URL
filter is a Bloom filter, shared cluster-wide, and it **cannot delete** — so a
single tag would bar a single URL from the crawl **permanently**, and a page
serving a rotating canonical would bar as many as it liked.

Four threats were considered: deduplication poisoning (critical), frontier
injection (low — a narrower channel than `<a href>` already is), ownership and
politeness evasion (low — both subsystems already handle it), and canonical
cycles (nil, given the design). The full write-up is in
`docs/Architecture.md#canonical-url-handling`.

One rule closes the critical one:

> **A canonical claim may only affect URLs on the host that made it.**

Defensible because a site can *already* control which of its own URLs get
crawled — `robots.txt`, `nofollow`, redirects. A same-host claim grants no
authority the site did not have. A cross-host claim would grant authority over
someone else's resources to whoever can publish a tag.

**The rule is a security boundary and is not configurable.**
`CRAWLER_CANONICAL_ENABLED=false` removes the feature; nothing keeps it and
relaxes the boundary.

Comparison is on the **host**, not the origin — an `http` page may name its
`https` self, because ownership and politeness both key on the host. There is
no public-suffix list: `a.example.com` and `example.com` are different hosts
and a claim across them is refused. The conservatism runs in the direction
that costs coverage, not the direction that costs safety.

## 3. Files Added

| File | Purpose |
|---|---|
| `src/crawler/core/interfaces/canonical.py` | The `CanonicalPolicy` port, and the threat model in its module docstring |
| `src/crawler/core/models/canonical.py` | `CanonicalVerdict` |
| `src/crawler/infrastructure/http/canonical_policy.py` | `SameHostCanonicalPolicy` — the whole rule, deliberately under forty statements |
| `tests/test_canonical.py` | 73 tests in seven groups |
| `src/crawler/infrastructure/http/address_guard.py` | The SSRF guard: classification, the literal check, and the guarded resolver |
| `tests/test_address_guard.py` | 49 tests in four groups |
| `scripts/benchmark_canonical.py` | Per-branch cost, weighted mix, amplification bound |
| `docs/ARCHITECTURE_OVERVIEW.md` | Every diagram in one place |
| `docs/FINAL_PROJECT_SUMMARY.md` | The project in one document, including lessons learned |
| `docs/REPOSITORY_STATISTICS.md` | **Generated.** Never edit by hand |
| `docs/SESSION_HANDOFF_M20.md` | This file |

`docs/SESSION_HANDOFF_M19.md` was deleted, per the one-handoff rule.

## 4. What the Reconciliation Found

None of this was a code defect; all of it was documentation that had stopped
being true, and none of it was catchable by any existing test.

- **`README.md` still announced "Status: Milestone 18"** after 19 shipped. The
  README *was* edited during M19 — the status line was simply missed.
- **`CURRENT_PROJECT_STATE.md` contradicted itself.** Its "Remaining" table
  listed "Deployment tooling — no container image or manifest" thirty lines
  below the section describing the Dockerfile, compose stack, and CI that M19
  delivered.
- **`Architecture.md` contradicted itself.** "Why a local frontier" asserted in
  the present tense that the frontier is in-memory, that queued work is lost
  if a node dies, and that `FrontierRepository` is "the durable shared store"
  reserved for a later milestone — five milestones after `DurableFrontier`
  shipped, and directly contradicted by a table further down the same file.
- **The handbook documented directories that do not exist** — top-level
  `benchmarks/` and `configs/` — plus a `docs/` layout naming files that were
  renamed or deleted, and a nested `tests/core|application|…` tree that was
  never built. The suite is flat.
- **Nine shipped docstrings promised delivered work as future.** One was not
  merely stale but wrong: `crawler_service.py` claimed the durable-frontier
  milestone "removes" the drop on a full frontier. It does not —
  `DurableFrontier` delegates capacity to the `LocalFrontier` it holds.

## 5. The Four New `check_docs.py` Checks

Written so the four failures above cannot recur:

- **milestone agreement** — exactly one `SESSION_HANDOFF_M<n>.md` exists, its
  `n` matches the highest milestone section in `CURRENT_PROJECT_STATE.md`, and
  the README's status line agrees with both.
- **roadmap freshness** — fails when a "Remaining" row names something whose
  artefact is already in the tree.
- **repository statistics** — `REPOSITORY_STATISTICS.md` is *generated* from
  the source, and CI fails when the file and the repository disagree.
  Regenerate with `uv run python scripts/check_docs.py --write`.
- **a silent skip made loud** — `check_named_events` previously `continue`d
  when it could not find its anchor, which meant a reworded document printed
  "ok". It now fails, like every other check in the file.

All three new checks fired on their first run, which is the only evidence
worth having that a check works.

## 6. Two Test-Suite Fixes

**The suite was three minutes slower than it needed to be, for two
milestones.** `test_one_hundred_thousand_dispatches` was documented as a
pathology — 4.8 s alone, 165–210 s in a full run — and worked around rather
than investigated. It was never the scheduling work: pytest was capturing the
~300,000 DEBUG records the test emits, and nothing in it asserts on a log
record. It now disables logging for its duration, restored in a `finally`.
`tests/test_politeness.py` went from ~170 s to **6 s**.

**The `testcontainers.redis` deprecation warning is gone.** The import now
prefers `testcontainers.community.redis` and falls back, so the suite is clean
against either version of a test-only dependency without pinning a floor.

## 7. Deliberate Non-Decisions

**`FrontierRepository` was kept**, as instructed, and its docstring now says
plainly that it is reserved for future extension and intentionally
unimplemented, along with what shape of question it answers and why durability
arrived through `Frontier` instead. Removing it would also have been a
breaking change to the public API as `CHANGELOG.md` defines it.

**The five never-constructed event types were kept**, for consistency with
that decision and because removing them buys tidiness rather than correctness.

**One rejection counter, not two.** The milestone brief asked for both
"canonical rejected" and "cross-host rejected" metrics. Naming a foreign host
is the *only* ground on which a claim is refused, so a second counter would be
a second name for the same number — and two names for one number is how a
metric and its documentation come to disagree. `CrawlProgress.canonical_rejected`
documents this, and says where the split should go if a second ground is ever
added: the reason belongs on the verdict first.

**No public-suffix list.** Treating `a.example.com` and `b.example.com` as the
same site would need one, would add a data file and an update obligation, and
would only ever *widen* what a claim can reach. Refusing to guess is the safe
direction.

## 7b. The Release Review, and What It Closed

The repository was reviewed after the milestone was declared complete, as
though for the first time. That review found two real blockers, and both are
worth carrying forward as lessons rather than as history.

**A canonical claim bypassed `CRAWLER_MAX_DEPTH`.** The depth limit was
enforced in one place and applied only to a page's links. A claim was placed
at `depth + 1` unchecked; each fetched page's claim was placed unchecked in
turn; a chain of pages naming one another walked as far as it liked
(`max_depth=2` fetched thirteen pages). The 64 canonical tests never varied
`max_depth`, because depth was not what canonical handling was *about* — which
is exactly why the defect survived them.

The fix routes the claim through the **same** `_within_depth` call the links
use, so "the same rule" is shared code rather than a claim, and a guard
asserts the call is still there.

**Nothing stopped the crawler reaching non-public addresses.** `PRD.md`
SR-004 scoped the product to publicly accessible resources and nothing
enforced it. See §9 items 40–42.

**Three smaller items**, all closed: a malformed canonical claim could end a
crawl iteration; the redirect/`robots.txt` boundary was undocumented; there
was no coverage measurement.

## 8. Quality Gates

| Gate | Result |
|---|---|
| Ruff Format | 211 files, clean |
| Ruff Lint | All checks passed |
| MyPy (strict) | 211 files, no issues |
| Pytest | **2,143 passed**, 0 failed |
| Coverage | **93.4%**, gated at 90% |
| Documentation | `check_docs.py` — all eight groups pass |
| Benchmarks | 17 scripts, all run |

122 tests added: 73 in `tests/test_canonical.py`, 49 in
`tests/test_address_guard.py`.

## 9. Important Notes for Anyone Working Here Next

Items 1–33 carry forward from M18 and M19 and still hold. New:

34. **The canonical rule is a security boundary, not a feature flag.** If a
    future change adds a setting that permits cross-host claims, it has
    reopened a permanent denial-of-crawl vector against arbitrary third
    parties. `test_the_boundary_has_no_configuration` fails the build if
    `CanonicalConfig` grows a second field. Do not "fix" that test.

35. **Nothing may reach a frontier without passing deduplication.** This is
    what makes canonical cycles terminate. An optimisation that placed an
    honoured claim directly would reintroduce unbounded processing on two
    pages that name each other.

36. **`CrawlerService` must not read `.host`.** An AST guard over its
    executable source enforces it. The rule lives in one place.

37. **`REPOSITORY_STATISTICS.md` is generated.** Edit `render_statistics()` in
    `scripts/check_docs.py`, then run it with `--write`. Editing the Markdown
    directly makes CI fail on the next push.

38. **`SameHostCanonicalPolicy` is bounded at forty statements by a test.**
    Not a style rule: the security property should be checkable by reading one
    screen, and a module that grew past that has acquired something a reader
    must establish before they can establish the rule. If it needs to grow,
    that is a design conversation rather than a threshold to raise.

39. **The policy is constructed fresh, not memoised.** It is the one thing the
    composition root deliberately does not cache. It is stateless, so two
    instances are indistinguishable, and a cached reference would imply an
    identity that does not exist and invite someone to inspect it.

40. **The address guard has two halves and needs both.** `GuardedResolver`
    covers hostnames — including every redirect hop, because the connector
    resolves each one. The fetcher's literal check covers hosts that are
    already IP addresses, which aiohttp resolves by *not* resolving. Removing
    either leaves a bypass, and the bypass is spelled differently in each case.

41. **The address check is on the resolved address, never the URL text.** A
    hostname whose A record points at `127.0.0.1` is an ordinary DNS
    configuration and an SSRF vector, and it is invisible to any check on the
    string.

42. **`CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES` is all-or-nothing on purpose.**
    Do not add per-range exemptions. Every deployment that has needed this so
    far wants the guard gone entirely (a loopback test server), and a partial
    exemption is a security boundary whose shape nobody can hold in their head.

43. **Coverage is not in `addopts`.** It costs about a third of the suite's
    runtime, and the runtime is what makes the suite something a contributor
    runs before every commit. `--cov` applies the gate; the threshold lives in
    `pyproject.toml` so there is one number in one place.

44. **The redirect/robots gap is documented, not fixed.** Rules are evaluated
    once on the dispatched URL. Closing it properly means following hops by
    hand, which changes timeout accounting, loop detection, and the meaning of
    `final_url`. If someone takes that on, it is a fetch-path change and
    deserves its own release.

## 10. Next Milestone

**There is none.** The project is feature complete and every roadmap item is
delivered. `docs/CURRENT_PROJECT_STATE.md` §*Future direction* and
`docs/FINAL_PROJECT_SUMMARY.md` §*Future work* list directions that would
strengthen the project without expanding its scope — larger-scale validation,
frontier sharding within a node, a query surface over the flight recorder,
reproducible container builds.

The bar for any of them is the one every milestone was held to: does it
strengthen the architecture, or only add to it?

---

This handoff document is temporary and may be replaced if further work begins.
