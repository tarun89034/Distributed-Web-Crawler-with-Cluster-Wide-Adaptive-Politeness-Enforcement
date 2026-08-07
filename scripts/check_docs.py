"""Verify that the documentation's factual claims still match the repository.

The engineering handbook asks contributors to check counts against the
repository rather than against the previous document, "because copying a figure forward is how a
document becomes confidently wrong, and it has happened here". It has happened
here more than once: a README that claimed thirty-nine domain events were
published when twenty-four were, and a handoff whose two sections disagreed
about whether ten event types or seven stayed off the stream. Neither was
catchable by any test, because neither was a defect in the code.

This is that check, mechanised. It reads the *claims* out of the documents and
the *facts* out of the source, and fails when they part company.

What it deliberately does not do is judge prose. There is no way to
mechanically verify "ownership is derived", and pretending otherwise would
produce a checker that passes while the document is wrong about everything
that matters. It checks numbers, names, and links — the things that are
verifiable and that rot silently.

Run with::

    uv run python scripts/check_docs.py

Exits ``0`` when every claim holds, ``1`` otherwise, listing each
disagreement. Wired into CI as the documentation gate.
"""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

_REPOSITORY: Final = Path(__file__).resolve().parent.parent
_SRC: Final = _REPOSITORY / "src" / "crawler"
_DOCS: Final = _REPOSITORY / "docs"
_STATE: Final = _DOCS / "CURRENT_PROJECT_STATE.md"


@dataclass(frozen=True, slots=True)
class Finding:
    """One disagreement between a document and the repository."""

    where: str
    claim: str
    actual: str

    def render(self) -> str:
        """Return the finding as one line, for a terminal or a CI log."""
        return f"  {self.where}: documented {self.claim}, found {self.actual}"


# ---------------------------------------------------------------------------
# Facts, read from the source
# ---------------------------------------------------------------------------


def _python_files(*directories: Path) -> Iterator[Path]:
    """Yield every Python file under ``directories``, caches excluded."""
    for directory in directories:
        for path in sorted(directory.rglob("*.py")):
            if "__pycache__" not in path.parts:
                yield path


def _classes_in(path: Path) -> list[str]:
    """Return every top-level class name defined in ``path``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [node.name for node in tree.body if isinstance(node, ast.ClassDef)]


def port_count() -> int:
    """Return the number of ports declared in ``core.interfaces``."""
    return sum(
        len(_classes_in(path))
        for path in _python_files(_SRC / "core" / "interfaces")
        if path.name != "__init__.py"
    )


def event_names() -> list[str]:
    """Return every domain event type defined in ``core.events``."""
    return _classes_in(_SRC / "core" / "events" / "events.py")


def service_count() -> int:
    """Return the number of application service modules."""
    return sum(
        1 for path in _python_files(_SRC / "application" / "services") if path.name != "__init__.py"
    )


def publishing_service_count() -> int:
    """Return how many application services accept the event publisher port."""
    return sum(
        1
        for path in _python_files(_SRC / "application" / "services")
        if "events: EventPublisher" in path.read_text(encoding="utf-8")
    )


def configured_variables() -> set[str]:
    """Return every ``CRAWLER_*`` variable the loader actually reads.

    The loader is the authority deliberately, and only quoted occurrences
    count: it is the one place in the codebase that names an environment
    variable in order to read it, and a prose mention of ``CRAWLER_*`` in a
    docstring is not a setting.
    """
    source = (_SRC / "core" / "config" / "loader.py").read_text(encoding="utf-8")
    return set(re.findall(r'"(CRAWLER_[A-Z0-9_]+)"', source))


def developer_variables() -> set[str]:
    """Return ``CRAWLER_*`` variables read by the test harness rather than the loader.

    ``CRAWLER_TEST_REDIS_URL`` is the only one today. It is documented, it
    does something, and the loader has never heard of it — so without this the
    coverage check would report a correct document as wrong.
    """
    return {
        name
        for path in _python_files(_REPOSITORY / "tests")
        for name in re.findall(r'"(CRAWLER_TEST_[A-Z0-9_]+)"', path.read_text(encoding="utf-8"))
    }


def event_categories() -> tuple[set[str], set[str], set[str]]:
    """Return the published, infrastructure-only, and unconstructed events.

    Categorised by *where the type is named* outside its own definition: an
    event an application service constructs is published, one only an adapter
    constructs reaches a log record and nothing else, and one nobody names at
    all is a dead definition.
    """
    application = _layer_text(_SRC / "application")
    infrastructure = _layer_text(_SRC / "infrastructure")
    published: set[str] = set()
    infra_only: set[str] = set()
    unconstructed: set[str] = set()
    for name in event_names():
        word = re.compile(rf"\b{re.escape(name)}\b")
        if word.search(application):
            published.add(name)
        elif word.search(infrastructure):
            infra_only.add(name)
        else:
            unconstructed.add(name)
    return published, infra_only, unconstructed


def _layer_text(root: Path) -> str:
    """Return every Python source file under ``root`` concatenated."""
    return "\n".join(path.read_text(encoding="utf-8") for path in _python_files(root))


def source_file_counts() -> tuple[int, int, int]:
    """Return the number of Python files in ``src``, ``tests``, and ``scripts``."""
    return (
        sum(1 for _ in _python_files(_REPOSITORY / "src")),
        sum(1 for _ in _python_files(_REPOSITORY / "tests")),
        sum(1 for _ in _python_files(_REPOSITORY / "scripts")),
    )


def benchmark_count() -> int:
    """Return the number of benchmark scripts."""
    return len(list((_REPOSITORY / "scripts").glob("benchmark_*.py")))


def declared_version() -> str:
    """Return the version in ``crawler/__init__.py``, the single source."""
    match = re.search(
        r'^__version__ = "([^"]+)"',
        (_SRC / "__init__.py").read_text(encoding="utf-8"),
        re.M,
    )
    if match is None:  # pragma: no cover - the package always declares one
        raise SystemExit("crawler/__init__.py declares no __version__")
    return match.group(1)


# ---------------------------------------------------------------------------
# Claims, read from the documents
# ---------------------------------------------------------------------------


def _claim(text: str, pattern: str, label: str) -> int:
    """Return the number a documented claim states.

    Raises:
        SystemExit: If the claim cannot be found. A checker that silently
            skipped a claim it no longer recognises would pass a document it
            had stopped reading, which is worse than failing loudly.
    """
    match = re.search(pattern, text)
    if match is None:
        raise SystemExit(
            f"check_docs: could not find the {label!r} claim in "
            f"{_STATE.relative_to(_REPOSITORY)}.\n"
            "Either the document was reworded or the claim was removed; update "
            "this checker to match, rather than deleting the check."
        )
    return int(match.group(1).replace(",", ""))


def check_counts() -> list[Finding]:
    """Compare every counted claim in the project state with the repository."""
    text = _STATE.read_text(encoding="utf-8")
    findings: list[Finding] = []
    published, infra_only, unconstructed = event_categories()
    src_files, test_files, script_files = source_file_counts()

    comparisons = (
        (
            "ports",
            _claim(text, r"\| Ports \(`core\.interfaces`\) \| (\d+) \|", "ports"),
            port_count(),
        ),
        (
            "application services",
            _claim(text, r"\| Application services \| (\d+),", "services"),
            service_count(),
        ),
        (
            "publishing services",
            _claim(text, r"\| Application services \| \d+, of which (\d+) publish", "publishing"),
            publishing_service_count(),
        ),
        (
            "event types",
            _claim(text, r"\| Domain event types \| (\d+) defined", "event types"),
            len(event_names()),
        ),
        (
            "published events",
            _claim(text, r"\| Published \| (\d+) \|", "published events"),
            len(published),
        ),
        (
            "infrastructure-only events",
            _claim(text, r"\| Infrastructure-only \| (\d+) \|", "infra-only events"),
            len(infra_only),
        ),
        (
            "unconstructed events",
            _claim(text, r"\| Never constructed \| (\d+) \|", "unconstructed events"),
            len(unconstructed),
        ),
        (
            "configuration settings",
            _claim(text, r"\| Configuration settings \| (\d+) `CRAWLER_\*`", "config settings"),
            len(configured_variables()),
        ),
        (
            "source files (src)",
            _claim(text, r"\| Source files \| (\d+) in `src/`", "src files"),
            src_files,
        ),
        (
            "source files (tests)",
            _claim(text, r"\| Source files \| \d+ in `src/`, (\d+) in `tests/`", "test files"),
            test_files,
        ),
        (
            "source files (scripts)",
            _claim(
                text,
                r"\| Source files \| \d+ in `src/`, \d+ in `tests/`, (\d+) in `scripts/`",
                "script files",
            ),
            script_files,
        ),
        (
            "benchmark scripts",
            _claim(text, r"\| Benchmarks \| (\d+) scripts", "benchmarks"),
            benchmark_count(),
        ),
    )
    for label, documented, actual in comparisons:
        if documented != actual:
            findings.append(Finding(label, str(documented), str(actual)))

    # The three categories must also account for every event, or the breakdown
    # is internally consistent and still wrong.
    total = len(published) + len(infra_only) + len(unconstructed)
    if total != len(event_names()):  # pragma: no cover - arithmetic guard
        findings.append(
            Finding("event categorisation", f"{len(event_names())} events", f"{total} categorised")
        )
    return findings


def check_named_events() -> list[Finding]:
    """Check that events the project state *names* are in the right category."""
    text = _STATE.read_text(encoding="utf-8")
    _, infra_only, unconstructed = event_categories()
    findings: list[Finding] = []

    for label, expected, pattern in (
        (
            "infrastructure-only events",
            infra_only,
            # Stops at the first full stop. Names are backticked and contain
            # none, so this ends at the list and not at the paragraph — which
            # matters, because the sentence after it names a *port* whose type
            # would otherwise be read as a stray event.
            r"The infrastructure-only ten are ([^.]+)\.",
        ),
        (
            "unconstructed events",
            unconstructed,
            r"The unconstructed five are (.+?)\. They predate",
        ),
    ):
        match = re.search(pattern, text, re.S)
        if match is None:
            # Loudly, for the same reason `_claim` fails loudly: a checker
            # that quietly stops reading a reworded document is worse than no
            # checker, because it still prints "ok".
            raise SystemExit(
                f"check_docs: could not find the {label!r} list in "
                f"{_STATE.relative_to(_REPOSITORY)}.\n"
                "Either the document was reworded or the list was removed; update "
                "this checker to match, rather than deleting the check."
            )
        named = set(re.findall(r"`(\w+)`", match.group(1)))
        for missing in sorted(expected - named):
            findings.append(Finding(label, "not listed", f"{missing} belongs here"))
        for extra in sorted(named - expected):
            findings.append(Finding(label, f"{extra} listed", "it is in another category"))
    return findings


def check_configuration_documented() -> list[Finding]:
    """Check every readable setting is documented, and vice versa."""
    actual = configured_variables()
    known = actual | developer_variables()
    documented: set[str] = set()
    for path in (_REPOSITORY / "README.md", _DOCS / "Operations.md", _DOCS / "Deployment.md"):
        documented |= set(re.findall(r"CRAWLER_[A-Z0-9_]+", path.read_text(encoding="utf-8")))

    findings = [
        Finding("configuration", f"{name} is not documented", "the loader reads it")
        for name in sorted(actual - documented)
    ]
    # Documented-but-unread is reported the other way round, and is the worse
    # error: an operator sets it, sees nothing happen, and cannot tell a typo
    # from a bug.
    findings += [
        Finding("configuration", f"{name} is documented", "the loader never reads it")
        for name in sorted(documented - known)
    ]
    return findings


def check_version_agreement() -> list[Finding]:
    """Check the package version and the changelog's latest release agree."""
    version = declared_version()
    changelog = (_REPOSITORY / "CHANGELOG.md").read_text(encoding="utf-8")
    match = re.search(r"^## \[(\d+\.\d+\.\d+)\]", changelog, re.M)
    if match is None:
        return [Finding("CHANGELOG.md", "a released version", "none")]
    if match.group(1) != version:
        return [Finding("CHANGELOG.md", f"latest release {match.group(1)}", f"package {version}")]
    return []


def check_internal_links() -> list[Finding]:
    """Check that every relative Markdown link between documents resolves.

    Catches the commonest documentation break there is: a milestone deletes
    its predecessor's handoff and three documents keep pointing at it.
    """
    findings: list[Finding] = []
    for path in [_REPOSITORY / "README.md", *sorted(_DOCS.glob("*.md"))]:
        text = path.read_text(encoding="utf-8")
        for target in re.findall(r"\]\(([^)#:]+\.md)(?:#[^)]*)?\)", text):
            if (path.parent / target).resolve().exists():
                continue
            findings.append(
                Finding(
                    path.relative_to(_REPOSITORY).as_posix(), f"a link to {target}", "no such file"
                )
            )
    return findings


def handoff_milestone() -> int | None:
    """Return ``n`` from the session handoff, or ``None`` if there is none.

    ``None`` is the ordinary state of a finished project: session handoffs are
    a *development* artefact — what the last milestone did and what the next
    must not break — and a repository with no next milestone has nothing to
    hand off. They are not published.

    While development is in progress exactly one must exist, and **two is
    still an error**: it means a milestone forgot to delete its predecessor's,
    which leaves two documents answering "what happened last" with different
    answers.

    Raises:
        SystemExit: If more than one handoff exists.
    """
    handoffs = sorted(_DOCS.glob("SESSION_HANDOFF_M*.md"))
    if not handoffs:
        return None
    if len(handoffs) > 1:
        names = ", ".join(path.name for path in handoffs)
        raise SystemExit(
            f"check_docs: found {len(handoffs)} session handoffs: {names}.\n"
            "At most one may exist; each milestone deletes its predecessor's."
        )
    match = re.fullmatch(r"SESSION_HANDOFF_M(\d+)\.md", handoffs[0].name)
    if match is None:  # pragma: no cover - the glob guarantees the shape
        raise SystemExit(f"check_docs: cannot read a milestone number from {handoffs[0].name}")
    return int(match.group(1))


def state_milestone() -> int:
    """Return the highest milestone the project state documents as complete."""
    text = _STATE.read_text(encoding="utf-8")
    milestones = [int(number) for number in re.findall(r"^\*\*M(\d+) — ", text, re.M)]
    if not milestones:
        raise SystemExit(
            f"check_docs: {_STATE.relative_to(_REPOSITORY)} documents no milestone sections.\n"
            "Expected headings of the form `**M20 — Title.**`."
        )
    return max(milestones)


def check_milestone_agreement() -> list[Finding]:
    """Check every document naming a milestone names the same one.

    The check that would have caught the two staleness defects milestone 20
    found: a README still announcing milestone 18 after 19 shipped, and a
    handoff whose number nothing compared against anything.
    """
    findings: list[Finding] = []
    handoff = handoff_milestone()
    state = state_milestone()
    # Only compared when a handoff exists. A published repository has none —
    # see `handoff_milestone` — and the README-versus-state check below is the
    # one that survives development, because both of those documents ship.
    if handoff is not None and handoff != state:
        findings.append(
            Finding("session handoff", f"milestone {handoff}", f"the state documents M{state}")
        )

    readme = (_REPOSITORY / "README.md").read_text(encoding="utf-8")
    stale = sorted(
        {
            int(number)
            for number in re.findall(r"\*\*Status: Milestone (\d+)", readme)
            if int(number) != state
        }
    )
    for number in stale:
        findings.append(
            Finding("README.md", f"Status: Milestone {number}", f"the state documents M{state}")
        )
    return findings


def check_roadmap_is_not_stale() -> list[Finding]:
    """Check no "Remaining" row describes something the repository already has.

    A roadmap that still lists delivered work is the failure mode that is
    hardest to see by reading, because the row is correct prose about a
    project that no longer exists. Each entry names the artefact whose
    presence would settle it.
    """
    text = _STATE.read_text(encoding="utf-8")
    remaining = text.partition("## Remaining")[2].partition("\n## ")[0]
    if not remaining.strip():
        return []

    settled = (
        ("Deployment tooling", "Dockerfile"),
        ("Canonical URL handling", "src/crawler/core/interfaces/canonical.py"),
    )
    return [
        Finding("CURRENT_PROJECT_STATE.md", f"{label!r} is remaining", f"{artefact} exists")
        for label, artefact in settled
        if label.lower() in remaining.lower() and (_REPOSITORY / artefact).exists()
    ]


def render_statistics() -> str:
    """Return ``REPOSITORY_STATISTICS.md``, derived entirely from the source.

    Generated rather than written, because a statistics document maintained by
    hand is the purest form of the problem this whole script exists for: every
    figure in it goes stale silently, and nothing but a reader's memory would
    ever notice.
    """
    published, infra_only, unconstructed = event_categories()
    src_files, test_files, script_files = source_file_counts()
    rows = (
        ("Version", declared_version()),
        ("Ports (`core.interfaces`)", str(port_count())),
        ("Application services", str(service_count())),
        ("— of which publish events", str(publishing_service_count())),
        ("Domain event types", str(len(event_names()))),
        ("— published to subscribers", str(len(published))),
        ("— infrastructure-only (logged)", str(len(infra_only))),
        ("— defined but never constructed", str(len(unconstructed))),
        ("Configuration variables (`CRAWLER_*`)", str(len(configured_variables()))),
        ("Source files (`src/`)", str(src_files)),
        ("Test files (`tests/`)", str(test_files)),
        ("Script files (`scripts/`)", str(script_files)),
        ("Benchmark scripts", str(benchmark_count())),
    )
    table = "\n".join(f"| {label} | {value} |" for label, value in rows)
    return f"""# Repository Statistics

<!-- GENERATED FILE — do not edit by hand.
     Regenerate with: uv run python scripts/check_docs.py --write
     CI fails when this file and the repository disagree. -->

Every figure below is derived from the source at generation time. None is
typed in, which is the point: a statistics document maintained by hand goes
stale one commit after it is written and gives no sign that it has.

| | |
|---|---|
{table}

## What the event categories mean

Domain events are defined in `crawler.core.events` and fall into three states,
and the distinction matters when reading the stream:

- **Published** events reach subscribers through the `EventPublisher` port,
  and are also emitted as a log record sharing the event's id.
- **Infrastructure-only** events are constructed inside adapters and become a
  log record and nothing else. Publishing is an application-layer act, and
  widening the stream to include them needs no new seam — only the same port,
  passed one layer down.
- **Never constructed** events are defined and built nowhere. They predate the
  subsystems that would have emitted them and were superseded before those
  subsystems were built. They are dead definitions, retained pending a
  decision to remove them rather than by oversight.

`docs/CURRENT_PROJECT_STATE.md` names which events are in which category, and
`scripts/check_docs.py` fails the build if a name is in the wrong list.

## Supported features

| Capability | Status |
|---|---|
| Distributed crawl execution across cooperating nodes | Implemented |
| Deterministic, derived domain ownership (consistent hashing) | Implemented |
| Cross-node work forwarding | Implemented |
| Cluster-wide URL deduplication (Redis-backed Bloom filter) | Implemented |
| URL normalisation | Implemented |
| Bounded priority frontier with deterministic ageing | Implemented |
| Durable frontier and crash recovery (opt-in) | Implemented |
| Per-domain token-bucket politeness | Implemented |
| Adaptive per-domain rate control (AIMD) | Implemented |
| HTTP fetching and HTML parsing | Implemented |
| `robots.txt` retrieval, caching, and enforcement | Implemented |
| `Crawl-delay` and `Retry-After` as politeness constraints | Implemented |
| Canonical URL handling (same-host only) | Implemented |
| Retry of transiently failed fetches | Implemented |
| Heartbeats, membership observation, failure detection, recovery | Implemented |
| Domain events with inline or queued dispatch | Implemented |
| Health, readiness, and metrics endpoints | Implemented |
| Startup validation and orderly shutdown | Implemented |
| Container image and development cluster | Implemented |

Out of scope by design — see `docs/PRD.md` §5: search indexing, ranking,
machine learning, JavaScript rendering, browser automation, and analytics.
"""


def check_statistics_current() -> list[Finding]:
    """Check the generated statistics document matches the repository."""
    path = _DOCS / "REPOSITORY_STATISTICS.md"
    expected = render_statistics()
    if not path.exists():
        return [Finding("REPOSITORY_STATISTICS.md", "a generated file", "it does not exist")]
    if path.read_text(encoding="utf-8") != expected:
        return [
            Finding(
                "REPOSITORY_STATISTICS.md",
                "figures matching the source",
                "they differ — regenerate with `--write`",
            )
        ]
    return []


def main() -> int:
    """Run every check and report."""
    if "--write" in sys.argv[1:]:
        path = _DOCS / "REPOSITORY_STATISTICS.md"
        path.write_text(render_statistics(), encoding="utf-8")
        print(f"wrote {path.relative_to(_REPOSITORY).as_posix()}")
        return 0

    groups = (
        ("counted claims", check_counts()),
        ("named events", check_named_events()),
        ("configuration coverage", check_configuration_documented()),
        ("version agreement", check_version_agreement()),
        ("milestone agreement", check_milestone_agreement()),
        ("roadmap freshness", check_roadmap_is_not_stale()),
        ("repository statistics", check_statistics_current()),
        ("internal links", check_internal_links()),
    )
    failed = False
    for label, findings in groups:
        if findings:
            failed = True
            print(f"FAIL  {label}")
            for finding in findings:
                print(finding.render())
        else:
            print(f"ok    {label}")

    if failed:
        print(
            "\nThe documentation disagrees with the repository. Fix the document, "
            "not this check —\nunless the check is the thing that is wrong, in which "
            "case say so in the commit message."
        )
        return 1
    print("\nDocumentation matches the repository.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
