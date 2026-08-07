"""Run every benchmark and write one consolidated report.

The individual benchmarks each answer a question about one subsystem. This
runs all of them and writes the answers into a single artefact, which is what
makes them useful over time rather than at one moment: a number is only
interesting beside the last number, and a report you have to reassemble by
hand from ten terminal scrollbacks is a report nobody compares.

Two outputs, deliberately:

- **Markdown**, for a human and for a pull request. Ordered, timed, and
  annotated with what failed.
- **JSON**, for anything that wants to diff two runs. Same content, no
  formatting decisions baked in.

Each benchmark runs in its own subprocess. That is not incidental: they
configure logging globally, some of them deliberately quieten it, and several
allocate hundreds of megabytes. Running them in-process would have each one's
setup leak into the next, and one crash would take the whole report with it —
whereas a subprocess that dies is one row that says so.

Run with::

    uv run python scripts/run_benchmarks.py
    uv run python scripts/run_benchmarks.py --only bloom,recovery
    uv run python scripts/run_benchmarks.py --output-dir build/benchmarks
"""

import argparse
import json
import platform
import subprocess
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

#: Every benchmark, in the order the system was built in. That ordering makes
#: the report read as a tour of the crawler rather than an alphabetical list,
#: and puts the cheap arithmetic first so a run fails fast on a broken import.
BENCHMARKS: Final[tuple[tuple[str, str], ...]] = (
    ("hashring", "Consistent hashing: lookup cost, load spread, movement on scale events"),
    ("frontier", "Local frontier: enqueue, dequeue, ageing, and snapshot cost"),
    ("politeness", "Token buckets: eligibility checks and per-domain memory"),
    ("redis", "Coordination store: round-trip cost of each repository operation"),
    ("fetcher", "HTTP fetching: connection pooling, and what it saves"),
    ("parser", "HTML parsing: pages and links per second"),
    ("forwarding", "Cross-node transport: encode, decode, and delivery throughput"),
    ("bloom", "Deduplication: sizing, false-positive rate, and memory per URL"),
    ("membership", "Cluster observation: snapshot and diff cost by cluster size"),
    ("recovery", "Failure detection and ring rebuild: convergence and reassignment"),
    ("adaptive_rate", "Adaptive rate control: convergence, throughput, and 429 reduction"),
    ("crawl_loop", "Crawl orchestration: per-iteration overhead and whole-crawl throughput"),
    ("durable_frontier", "Frontier durability: journal cost per URL, and recovery at depth"),
    ("robots", "Robots enforcement: per-dispatch decision cost, parsing, and matching"),
    ("events", "Event dispatch: publish cost by strategy, throughput, and failure containment"),
    ("retry", "Retry of failed fetches: decision cost, backoff registration, and the bound"),
    ("canonical", "Canonical claims: per-branch decision cost, weighted mix, and the bound"),
)

#: How long any one benchmark may take before it is abandoned. Generous —
#: the Bloom benchmark inserts a million URLs — but bounded, because a report
#: that never finishes is worse than one with a row marked "timed out".
DEFAULT_TIMEOUT_SECONDS: Final = 900.0

_SCRIPTS = Path(__file__).resolve().parent
_REPOSITORY = _SCRIPTS.parent


@dataclass(frozen=True, slots=True, kw_only=True)
class BenchmarkRun:
    """What one benchmark did.

    Attributes:
        name: The benchmark's short name.
        description: What it measures.
        status: ``ok``, ``failed``, ``timed-out``, or ``missing``.
        duration_seconds: How long it took.
        exit_code: The subprocess's exit code, or ``None`` if it never ran.
        measurements: The result lines it produced, cleaned of log furniture.
        error: Why it did not succeed, when it did not.
    """

    name: str
    description: str
    status: str
    duration_seconds: float
    exit_code: int | None = None
    measurements: tuple[str, ...] = field(default_factory=tuple)
    error: str | None = None

    @property
    def ok(self) -> bool:
        """Whether the benchmark completed."""
        return self.status == "ok"


def script_for(name: str) -> Path:
    """Return the path of the benchmark script called ``name``."""
    return _SCRIPTS / f"benchmark_{name}.py"


def run_one(name: str, description: str, *, timeout: float) -> BenchmarkRun:
    """Run one benchmark in a subprocess and capture what it reported."""
    path = script_for(name)
    if not path.exists():
        return BenchmarkRun(
            name=name,
            description=description,
            status="missing",
            duration_seconds=0.0,
            error=f"{path.name} does not exist",
        )

    started = time.perf_counter()
    try:
        completed = subprocess.run(
            [sys.executable, str(path)],
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=_REPOSITORY,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return BenchmarkRun(
            name=name,
            description=description,
            status="timed-out",
            duration_seconds=time.perf_counter() - started,
            error=f"exceeded {timeout:.0f}s",
        )

    elapsed = time.perf_counter() - started
    # The benchmarks log to stderr through the project's own logging, so that
    # is where the measurements are. stdout is captured too, since a future
    # benchmark may print instead.
    measurements = _measurements(completed.stderr, completed.stdout)
    if completed.returncode != 0:
        return BenchmarkRun(
            name=name,
            description=description,
            status="failed",
            duration_seconds=elapsed,
            exit_code=completed.returncode,
            measurements=measurements,
            error=_last_error(completed.stderr) or f"exit code {completed.returncode}",
        )
    return BenchmarkRun(
        name=name,
        description=description,
        status="ok",
        duration_seconds=elapsed,
        exit_code=0,
        measurements=measurements,
    )


def _measurements(stderr: str, stdout: str) -> tuple[str, ...]:
    """Return the result lines from a benchmark's output.

    The benchmarks log through the project's structured logger, so each line
    carries a timestamp, a level, and a logger name before the measurement.
    Those are stripped here rather than in the benchmarks themselves: the
    benchmarks are useful on their own at a terminal, and the prefix is what
    makes them greppable there.
    """
    lines: list[str] = []
    for raw in (stderr + "\n" + stdout).splitlines():
        line = raw.rstrip()
        if not line or "benchmark." not in line:
            continue
        # "<timestamp> LEVEL benchmark.name - <measurement>"
        _, separator, measurement = line.partition(" - ")
        lines.append(measurement.strip() if separator else line.strip())
    return tuple(lines)


def _last_error(stderr: str) -> str | None:
    """Return the last traceback line, which names what actually failed."""
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    for line in reversed(lines):
        if line.startswith(("Traceback", "  File")):
            continue
        if ":" in line and not line.startswith(("20", "#")):
            return line
    return None


def render_markdown(runs: Sequence[BenchmarkRun], *, started_at: datetime) -> str:
    """Return the consolidated report, for a human."""
    total = sum(run.duration_seconds for run in runs)
    failures = [run for run in runs if not run.ok]

    lines = [
        "# Benchmark report",
        "",
        f"- Run at: {started_at.isoformat()}",
        f"- Python: {platform.python_version()} on {platform.system()} {platform.machine()}",
        f"- Benchmarks: {len(runs)} ({len(runs) - len(failures)} ok, {len(failures)} not)",
        f"- Total time: {total:.1f}s",
        "",
        "All figures come from the benchmark scripts in `scripts/`, each run in",
        "its own subprocess. Numbers from different machines are not comparable;",
        "numbers from the same machine across two commits are.",
        "",
        "## Summary",
        "",
        "| Benchmark | Status | Time | Measures |",
        "|---|---|---|---|",
    ]
    for run in runs:
        mark = "ok" if run.ok else f"**{run.status}**"
        lines.append(f"| `{run.name}` | {mark} | {run.duration_seconds:.1f}s | {run.description} |")

    if failures:
        lines += ["", "## Did not complete", ""]
        for run in failures:
            lines.append(f"- **{run.name}** — {run.status}: {run.error}")

    lines += ["", "## Measurements", ""]
    for run in runs:
        lines += [f"### {run.name}", "", f"_{run.description}_", ""]
        if not run.measurements:
            lines += ["No output captured.", ""]
            continue
        lines += ["```", *run.measurements, "```", ""]
    return "\n".join(lines) + "\n"


def render_json(runs: Sequence[BenchmarkRun], *, started_at: datetime) -> str:
    """Return the same content, for anything that diffs two runs."""
    return json.dumps(
        {
            "started_at": started_at.isoformat(),
            "python": platform.python_version(),
            "platform": f"{platform.system()} {platform.machine()}",
            "total_seconds": sum(run.duration_seconds for run in runs),
            "runs": [asdict(run) for run in runs],
        },
        indent=2,
        sort_keys=True,
    )


def build_parser() -> argparse.ArgumentParser:
    """Return the argument parser for this script."""
    parser = argparse.ArgumentParser(
        prog="run_benchmarks",
        description="Run every benchmark and write one consolidated report.",
    )
    parser.add_argument(
        "--only",
        default="",
        help="Comma-separated benchmark names to run. Defaults to all of them.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=_REPOSITORY / "build" / "benchmarks",
        help="Where to write the report. Created if it does not exist.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="Seconds any one benchmark may take before it is abandoned.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the selected benchmarks and write the report."""
    args = build_parser().parse_args(argv)
    selected = _select(args.only)
    if not selected:
        sys.stderr.write(f"no benchmark matches {args.only!r}\n")
        return 2

    started_at = datetime.now(UTC)
    runs: list[BenchmarkRun] = []
    for index, (name, description) in enumerate(selected, start=1):
        sys.stdout.write(f"[{index}/{len(selected)}] {name} ... ")
        sys.stdout.flush()
        run = run_one(name, description, timeout=args.timeout)
        runs.append(run)
        sys.stdout.write(f"{run.status} ({run.duration_seconds:.1f}s)\n")

    output: Path = args.output_dir
    output.mkdir(parents=True, exist_ok=True)
    report = output / "benchmark-report.md"
    data = output / "benchmark-report.json"
    report.write_text(render_markdown(runs, started_at=started_at), encoding="utf-8")
    data.write_text(render_json(runs, started_at=started_at), encoding="utf-8")

    failed = [run for run in runs if not run.ok]
    sys.stdout.write(f"\nreport: {report}\n")
    sys.stdout.write(f"data:   {data}\n")
    if failed:
        sys.stdout.write(f"{len(failed)} benchmark(s) did not complete\n")
        return 1
    return 0


def _select(only: str) -> list[tuple[str, str]]:
    """Return the benchmarks named by ``only``, or all of them."""
    if not only.strip():
        return list(BENCHMARKS)
    wanted = {name.strip() for name in only.split(",") if name.strip()}
    return [entry for entry in BENCHMARKS if entry[0] in wanted]


if __name__ == "__main__":
    sys.exit(main())
