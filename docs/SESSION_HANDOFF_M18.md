# Session Handoff — Milestone 18

Written for the next session. Read `docs/CURRENT_PROJECT_STATE.md` first for
where the project stands; this document covers only what milestone 18 did and
what the next one must not break. It replaces `SESSION_HANDOFF_M17.md`.

## 1. Milestone Summary

**Retry of Failed Fetches.** A fetch that fails transiently is now attempted
again. Before this, a failed URL was not merely unfetched but *gone* —
deduplication had already recorded it, so the next page linking to it would be
told it had been seen. A momentary DNS failure cost a page permanently.

A new `RetryPolicy` port decides whether, when, and why.
`ExponentialBackoffRetryPolicy` implements it in `infrastructure/scheduling`.
The attempt count rides on `QueueEntry.attempt`, so it journals with the entry
and survives a restart. The wait is registered with `PolitenessController` as
a fourth reason a domain is held back, through a new `RetryBackoffSink` port.

**No existing port changed. No event was redesigned.** Two events were added.

## 2. Architecture Decisions

**The policy is a port and the service asks it.** A retry is three judgements
— whether, when, why — and every one could reasonably be made differently.
Judgements that vary belong behind a port, beside AIMD and consistent hashing.
The orchestrator's job is to carry one out, not to make one.

Two guards keep that honest, and they read the *executable* source — docstrings
and comments stripped by re-emitting the parsed AST — because this milestone's
files are full of prose explaining why the algorithm is elsewhere, and a
naive grep cannot tell that from the algorithm itself.
`test_the_crawler_service_computes_no_backoff` fails if `crawler_service.py`
contains `multiplier`, `max_attempts`, `base_delay`, `max_delay`, or raises
anything to a power. `test_the_crawler_service_names_no_status_code` fails if
it names one. Both exist because the natural way to write this feature is two
`if` statements in the failure branch, and that version works and puts the
retry algorithm in two places within a year.

**The policy is pure.** No clock, no I/O, no state between calls; everything a
decision needs arrives on the `FetchFailure`. That makes it exhaustively
testable with no fixture, and it means there is no per-URL table to leak —
which was M17's handoff item 19, and the trap this milestone was most likely
to fall into.

**The attempt count lives on the queue entry.** The alternative — a table
inside the policy keyed by URL — is worse in two independent ways. It dies on
restart, which matters more here than elsewhere because the durable frontier's
delivery is at-least-once and re-dispatches in-flight URLs after a crash; a
count that reset would let a dead host be retried from scratch every bounce.
And it is unbounded.

`QueueEntry.attempt` is one integer per queued URL, gone when the URL is. It
is read back from the journal with a default of `1`, so a journal written by
an M17 build recovers as a set of first attempts — which is what those entries
were. **`FRONTIER_SCHEMA_VERSION` was deliberately not bumped**: the field is
optional in both directions, and an older build reading a newer journal loses
a count rather than refusing the file.

`for_retry()` preserves everything else. `discovered_at` still records when
the URL was *first* seen, so queue-age metrics keep measuring what they were
built for. Priority is unchanged — promoting a retry would let one failing
domain crowd out healthy work, demoting one would bury a URL that is probably
fine.

**The wait is the politeness controller's fourth brake.** It already held
every reason a domain waits and applied the longest of them; a retry backoff is
a fourth of exactly that shape. The rejected alternative is worth recording
because it looks simpler: a per-entry `earliest_dispatch_at` honoured by the
dispatch gate would be more precise — it would hold the URL rather than the
domain — and it would put a new conditional inside `select()` and
`next_wakeup()`, which is the most invariant-sensitive code in the system.

Two consequences, both deliberate:

- **The backoff is a floor, not a schedule.** A retried entry re-enters at the
  back of its priority class, so it is attempted *no sooner than* the deadline
  rather than at it. "No sooner than" is the promise a backoff needs to make.
- **The whole domain is held, not just the URL.** The same call `Retry-After`
  already made, and defensible: a host that just timed out is evidence about
  the host, which is why the failure is already reported to the rate
  controller.

The backoff is held in its own field rather than reusing `retry_after_until`,
because one is the site's instruction and the other is this crawler's decision,
and a backoff must never shorten a deadline the site set for itself.
Registration **extends rather than replaces** — a later registration that moved
the deadline earlier would let a flurry of failures reduce the wait.

**The backoff is registered before the entry is resubmitted, and the order is
load-bearing.** Under concurrency a peer worker could otherwise peek the
requeued entry and dispatch it in the window between the two calls, retrying a
URL that had just failed with no wait at all. The cost is that a submission
which then fails leaves a domain briefly held for a retry that never happened
— a few seconds of extra politeness towards a host that has just failed.
`test_the_backoff_is_registered_before_the_requeue` pins the order.

**A retryable status short-circuits before the parser.** A `503` used to flow
into the parser and produce `COMPLETED` with zero links. Harmless until
retries existed; now it decides whether the page is ever fetched. It produces
`FETCH_FAILED` carrying the status code, so `fetched` and `failed` are both
true of it — a response arrived and it was not usable. **This is the one
behaviour change to shipped semantics in this milestone.**

`CrawlStatus.FETCH_FAILED`'s docstring was widened from "No response arrived"
to "No usable response was obtained". One outcome rather than two, because the
loop above responds to both identically.

**The port has two methods, and the second is not a convenience.**
`is_transient_status` is asked *earlier* than `decide` and on every response
rather than every failure: a response either is a page to parse or is a failure
to act on, and until that is settled there is no `FetchFailure` to hand over.
Answering it at the call site would be the retry algorithm leaking one layer
up. It returns `False` for everything when retrying is disabled, which is what
makes `CRAWLER_RETRY_ENABLED=false` reproduce pre-milestone behaviour exactly.

**Two unrelated classes are now called `RetryPolicy`.**
`core.interfaces.RetryPolicy` retries fetches;
`infrastructure.persistence.RetryPolicy` bounds Redis command backoff and
predates it. `composition.py` is the only module naming both and aliases the
second to `RedisRetryPolicy` on import, with a comment saying why. The root's
accessors are `fetch_retry_policy` and `retry_policy` respectively.

**The retry counters live on `CrawlProgress`, not on the policy.** The loop is
the only thing that sees both halves: a policy can report how many retries it
ordered and can never know whether any worked. `retries_pending` is *derived*
— scheduled minus attempted, clamped at zero — because those two are the only
figures anything observes and a third counter could disagree with both.

## 3. Files Added

| File | Lines |
|---|---|
| `src/crawler/core/models/retry.py` | 195 |
| `src/crawler/core/interfaces/retry.py` | 101 |
| `src/crawler/infrastructure/scheduling/retry.py` | 167 |
| `tests/test_retry.py` | 1,108 |
| `scripts/benchmark_retry.py` | 255 |
| `docs/SESSION_HANDOFF_M18.md` | this file |

## 4. Files Modified

**Source**

- `core/models/frontier.py` — `QueueEntry.attempt`, `is_retry`, `for_retry()`,
  and a `__post_init__` that refuses an attempt below 1
- `core/models/crawl.py` — `CrawlOutcome` gained `attempt`, `retry_scheduled`,
  `retry_exhausted`, `retry_delay_seconds`, `is_retry`; `CrawlProgress` gained
  six retry figures plus `retries_pending` and `mean_retry_delay_seconds`
- `core/models/politeness.py` — `retry_backoff_until` on the domain view,
  `retry_backoff_domains` on the snapshot
- `core/events/events.py` — `RetryScheduled`, `RetryExhausted` (39 → 41)
- `core/domain/enums.py` — `FETCH_FAILED` widened
- `core/config/schema.py` — `RetryConfig`, `DEFAULT_RETRY_STATUS_CODES`,
  `retry` on `ApplicationConfig`
- `core/config/loader.py` — the seven `CRAWLER_RETRY_*` settings and
  `_parse_status_codes`
- `core/interfaces/__init__.py`, `core/models/__init__.py`,
  `core/config/__init__.py`, `core/events/__init__.py` — exports
- `application/services/crawler_service.py` — `retry` and `retry_backoff`
  keywords; `_after_failed_fetch`, `_requeue`, `_announce_exhausted`,
  `_failure_outcome`; `_fetch` now takes the entry and short-circuits a
  transient status
- `infrastructure/scheduling/politeness.py` — `register_retry_backoff`,
  `clear_retry_backoff`, `retry_backoff_for`, `REASON_RETRY_BACKOFF`, and the
  fourth term in `_blocking_reason`, `_ready_at`, and `_view_for`
- `infrastructure/scheduling/crawl_loop.py` — retry aggregation in `_record`
- `infrastructure/persistence/frontier_store.py` — `attempt` in the payload,
  read with a default
- `infrastructure/observability/metrics.py` — `_retry_metrics`
- `bootstrap/composition.py` — the policy, the `RedisRetryPolicy` alias,
  `fetch_retry_policy`, injection into `CrawlerService`
- `bootstrap/diagnostics.py` — `_retry_findings()`, `retry` in the effective
  configuration

**Tests / scripts**

- `tests/crawl_support.py` — `Harness(retry=…, heals_after=…, frontier=…)`,
  `a_retry_config()`, `Page(heals_after=…)`, `FakeFetcher.attempts()`
- `scripts/run_benchmarks.py` — registered `retry` (16 scripts)

**Docs** — `CURRENT_PROJECT_STATE.md`, `README.md`, `Architecture.md`,
`Overview.md`, `Operations.md`, `Deployment.md`, `Runbooks.md`, `Benchmarks.md`

## 5. Public APIs Added or Changed

**New ports** (`core.interfaces`), 26 → 28

- `RetryPolicy` — `decide(failure)`, `is_transient_status(status_code)`
- `RetryBackoffSink` — `register_retry_backoff(domain, seconds)`

**New models** (`core.models`)

- `FetchFailure` — with `from_error`/`from_status` constructors, `had_response`,
  `description`
- `RetryDecision` — with `retry`/`give_up` constructors, `next_attempt_number`
- `REASON_TRANSIENT`, `REASON_EXHAUSTED`, `REASON_PERMANENT`, `REASON_DISABLED`

**New class** (`infrastructure.scheduling`)

- `ExponentialBackoffRetryPolicy` — `decide`, `is_transient_status`,
  `max_attempts`, `enabled`, `retry_status_codes`
- `REASON_RETRY_BACKOFF`

**Changed** — `CrawlerService.__init__` gained `retry` and `retry_backoff`,
both optional; omitting them is exactly the pre-milestone behaviour.
`QueueEntry` gained `attempt`, defaulted, so every existing construction is
still valid. `CompositionRoot` gained `fetch_retry_policy`.
`PolitenessController` gained three methods.

**Configuration** — seven new variables, all optional

| Variable | Default |
|---|---|
| `CRAWLER_RETRY_ENABLED` | `true` |
| `CRAWLER_RETRY_MAX_ATTEMPTS` | `3` |
| `CRAWLER_RETRY_BASE_DELAY_SECONDS` | `1.0` |
| `CRAWLER_RETRY_MULTIPLIER` | `2.0` |
| `CRAWLER_RETRY_MAX_DELAY_SECONDS` | `60.0` |
| `CRAWLER_RETRY_JITTER` | `true` |
| `CRAWLER_RETRY_STATUS_CODES` | `408,425,429,500,502,503,504` |

**Observable behaviour** — 8 metrics under `crawler_retr*`, absent on a node
not retrying or not crawling; a `crawler validate` finding `retry`; two new
event types on the stream.

## 6. Retry Flow Summary

```
  fetch
    │
    ├── exception ──▶ publish FetchFailed
    │
    └── response ──▶ publish FetchCompleted
                          │
                          └── is_transient_status(code)?  ──no──▶ parse, as before
                                        │ yes
                                        ▼
                     build FetchFailure(url, domain, attempt, status|error)
                                        │
                                        ▼
                          RetryPolicy.decide(failure)     ← core port, synchronous, pure
                                        │
              ┌─────────────────────────┴──────────────────────────┐
        should_retry                                        not should_retry
              │                                                    │
              ▼                                      reason == exhausted ──▶ publish RetryExhausted
   register_retry_backoff(domain, delay)                           │
              │                                                    ▼
              ▼                                          CrawlOutcome(FETCH_FAILED)
   scheduler.submit(entry.for_retry())  ──▶ publish URLQueued
              │
              ▼
     publish RetryScheduled
              │
              ▼
   CrawlOutcome(FETCH_FAILED, retry_scheduled=True)
```

`RetryScheduled` follows `URLQueued`, deliberately: the event says the retry
*was* queued rather than that one was intended.

## 7. Tests Added

**114 tests** in `tests/test_retry.py`; suite went 1,904 → 2,018.

- **Backoff sequence (5)** — growth by the multiplier, a multiplier of one as
  a constant delay, the cap, the first delay, the next attempt number
- **Attempt budget (5)** — the last permitted attempt, exhaustion named as
  such, `max_attempts=1`, an attempt beyond the budget given up rather than
  refused, the attempt number on a give-up
- **Retryable failures (21)** — every default status parametrised, eight
  permanent statuses parametrised, timeout, bare network error, redirect loop,
  oversized body, configurable statuses, empty status list
- **Disabled (3)** — nothing retried, no status transient, disabled outranking
  the other reasons
- **Jitter (5)** — bounded to the upper half, never immediate, reproducible
  from a seed, exact when off, its own generator
- **Configuration (12)** — defaults, on-by-default, five refusals, duplicate
  collapse, the loader, a malformed status list, the composition root, the two
  `RetryPolicy` classes kept apart
- **Models (8)** — a failure needing a status or an error, a zeroth attempt,
  two descriptions, `had_response`, a give-up carrying a delay, a negative
  delay
- **The attempt on the entry (6)** — the default, a zeroth attempt refused,
  `for_retry` preserving everything, immutability, **surviving the journal**,
  **a journal without the field recovering at attempt 1**
- **Backoff enforcement (13)** — holding, expiring, its own reason, extend but
  never shorten, zero, negative, longest-of against `Retry-After` in both
  directions, `next_wakeup` in both directions, the snapshot, clearing, the
  port
- **Crawl retrying (14)** — a network failure scheduling one, the second
  attempt's number, **a transient failure recovering**, a retryable status
  never parsed, a healed status completing, a permanent status, **max attempts
  respected**, exhaustion reported, the backoff holding the domain, depth
  preserved, parse failure not retried, robots denial not retried, a full
  frontier contained, the registration order
- **Retry disabled (3)** — reported and not requeued, **a transient status
  parsed like any other response**, an explicitly disabled policy
- **Events (5)** — scheduled published, a status named, exhaustion once,
  ordering after `URLQueued`, nothing on a permanent failure
- **Progress and metrics (5)** — scheduled, successful, failed-and-exhausted,
  pending never negative, mean absent before anything is retried
- **Architecture (9)** — the application layer naming no algorithm, the
  service computing no backoff, naming no status code, the algorithm only in
  infrastructure, the ports synchronous, the policy satisfying its port,
  holding no state, reading no clock, still holding no timer

The counts above were recounted from the file, not carried forward.

## 8. Benchmarks

`scripts/benchmark_retry.py`, registered in `run_benchmarks.py` (16 scripts).

| | Result |
|---|---|
| Retry decision, transient status | 0.92 µs |
| Retry decision, permanent status | 0.80 µs |
| Retry decision, jittered | 1.14 µs |
| **Transient-status check** | **0.10 µs** |
| Register a backoff | 0.79 µs |
| Gate check, backoff outstanding | 0.27 µs |
| Gate check, no backoff (ordinary) | 0.53 µs |
| Dead host, default budget | **3 requests, 2.5 s** |
| Dead host, `max_attempts=10` | 10 requests, 171 s |

The status check is the regression guard, because it is the only figure on the
*successful* path — every response that arrives is asked. The decision itself
is paid once per failed fetch, which has already spent a network timeout.

The gate check being cheaper *with* a backoff outstanding is not an error: an
outstanding deadline returns before the token bucket is consulted.

The last two rows are the point of the benchmark. They are not timings; they
are the **bound**, and a regression in them would be a retry loop rather than
a slow retry.

## 9. Quality Gates

All passing at the close of M18.

| Gate | Result |
|---|---|
| Ruff Format | 203 files, clean |
| Ruff Lint | All checks passed |
| MyPy (strict) | 203 files, no issues |
| Pytest | **2,018 passed**, 0 failed |
| Benchmarks | 16 scripts; `retry` run and recorded |

`uv` may not be on `PATH`; the project venv at `.venv/Scripts/` has every tool.
The gate is `scripts/check.sh` — `ruff format --check src tests scripts`.
Running `ruff format --check .` at the root instead also formats Markdown code
blocks under ruff 0.16 and reports `README.md:684`; that is a pre-existing
artefact of the wider invocation, not a regression.

## 10. Known Limitations

Belonging to future milestones, not defects:

- **Canonical URLs remain recorded and unused.**
- **No deployment tooling.**
- **`FrontierRepository`** remains defined, unimplemented, and uncalled.
- **Five event types** remain defined and never constructed.

Properties of retrying that are by design:

- **The backoff is a floor, not a schedule.** A retry happens no sooner than
  the deadline, not at it.
- **The backoff holds the whole domain.** Sibling URLs on a domain that just
  failed wait too.
- **A retry is not persisted as a retry.** The attempt count survives, but
  nothing records *why* an entry is on its third attempt; the events carry
  that and the events are in-process only.
- **Retries and adaptive rate control respond to the same evidence
  independently.** A host returning `503` is both retried and throttled.
  Neither consults the other, and that is the correct separation — but an
  operator tuning one should know the other is also reacting.
- **A parse failure is never retried**, even though a truncated response can
  produce one. Distinguishing "the bytes were wrong" from "the bytes were
  incomplete" needs evidence the parser does not currently return.

One pre-existing, unrelated pathology, still present:
`test_one_hundred_thousand_dispatches` runs in ~4.8 s alone and 165–210 s
inside a full suite run, dominated by pytest's log capture.

## 11. Next Milestone

No milestone is assigned. Two candidates, and they are not equally ready.

**Canonical URL handling.** Deliberately deferred three times now, and it
still needs a threat model before it needs code. The value is
attacker-controlled page content, and the obvious implementation — treat the
canonical URL as the deduplication key — lets one page permanently bar
arbitrary URLs from the crawl. Any session picking this up should start by
writing down what a hostile `<link rel="canonical">` can achieve, and only
then decide what the field is allowed to influence.

**Deployment tooling.** A container image, a manifest, a compose file for the
multi-node case. It adds no architecture, which is both why it is easy and why
it has waited: it strengthens nothing in `docs/PRD.md`'s goal list except
G-012. Worth doing when the crawler is going to be run by someone other than
its author.

The housekeeping item — removing `FrontierRepository` and the five dead event
types — is smaller than either and is not a milestone.

## 12. Important Notes for the Next Session

Constraints future work must preserve. Items 1–20 carry forward from M17 and
still hold; 21–27 are new.

1. **The parser applies no policy.**
2. **Application services never sleep, loop, or hold a timer.**
3. **Ownership stays derived.**
4. **The frontier journal is per node.**
5. **The inspect-to-consume window has no suspension point.**
6. **The frontier's read path touches no storage.**
7. **Write to the journal before memory, and compensate.**
8. **Storage stays in infrastructure.**
9. **Do not add a completion signal to the `Frontier` port** without
   discussing it first.
10. **There is exactly one robots enforcement point.**
11. **A domain waits for the longest of its constraints, never the shortest** —
    now four of them.
12. **`RobotsPolicy.evaluate` must never raise for an unreachable host.**
13. **`noindex` must stay inert.**
14. **Robots fetches are not politeness-gated, deliberately.**
15. **The eventing ports must stay synchronous.**
16. **Application code may name only `EventPublisher`.**
17. **Subscribers observe and never act.**
18. **A subscriber's exception must stay contained.**
19. **Do not make a subscriber's state unbounded.**
20. **Publishing is an application-layer act.**
21. **The retry ports must stay synchronous and the policy must stay pure.**
    No clock, no I/O, no state between calls. A policy that remembered
    anything per URL would be the unbounded-state trap of item 19 in a new
    place, and `test_the_policy_holds_no_state_between_decisions` pins the
    `__slots__` that prevent it.
22. **The crawl orchestrator must not compute any part of a retry.** Not a
    delay, not an attempt comparison, not a status classification. Two guards
    read the executable source and fail the build; if you need a new retry
    behaviour, the port gains a question rather than the service gaining an
    `if`.
23. **The attempt count stays on `QueueEntry`.** Anywhere else and it does not
    survive a restart, which is the one thing it exists to do.
24. **`attempt` must stay optional when read from the journal.** A default of
    `1` is what lets an older journal be recovered. Do not bump
    `FRONTIER_SCHEMA_VERSION` for a field that is compatible in both
    directions.
25. **Register the backoff before resubmitting.** Reversing it opens a window
    in which a peer worker dispatches the retry with no wait at all.
    `test_the_backoff_is_registered_before_the_requeue` guards it.
26. **A retry backoff must never shorten another constraint.** It is held in
    its own field for that reason, and registration extends rather than
    replaces.
27. **`CRAWLER_RETRY_ENABLED=false` must remain exactly the pre-M18
    behaviour**, including a `503` reaching the parser. That is what
    `is_transient_status` returning `False` when disabled buys, and
    `TestRetryDisabled` is the guard.

---

This handoff document is temporary and may be replaced by the next milestone's
handoff.
