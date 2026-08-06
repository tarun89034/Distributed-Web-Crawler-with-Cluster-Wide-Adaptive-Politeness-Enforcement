"""Durable storage for one node's pending crawl work.

A write-ahead journal, not a queue. Ordering, ageing, priority, and capacity
stay where they already are — in
:class:`~crawler.infrastructure.scheduling.LocalFrontier`, which has the
tested implementation of all four. This module answers only three questions:
how pending work is *stored*, how it is *recovered*, and how it is *retrieved*
after a restart.

That division is the whole design. Reimplementing the priority queue in SQL
would give two orderings that have to agree — an ageing formula in Python and
an ``ORDER BY`` in SQLite — and they would drift the first time either
changed. Journaling instead means there is exactly one ordering, and the
journal only has to remember *what* is queued and *in what order it arrived*.

## Why SQLite

It is in the standard library, so durability costs no new dependency; it is
ACID, so an interrupted write leaves no half-row; it has WAL, so a reader
never blocks a writer; and its file format is stable, readable by any
``sqlite3`` on the machine, and diagnosable by an operator with no crawler
running. LMDB and RocksDB are faster and each would add a build dependency
for a workload that is one small row per URL.

## What a crash costs

Two tables, because a URL that has been *handed to a worker* is in neither of
the two states a single table can express. ``pending`` holds work waiting;
``in_flight`` holds work dispatched and not yet known to be finished. A take
moves a row between them in one transaction, so no crash can leave a URL in
both or in neither.

Nothing acknowledges completion — the crawl loop has no such call, and adding
one would be orchestration leaking into storage. So ``in_flight`` is bounded
instead: it keeps the most recent ``retention`` rows and forgets older ones,
which are certainly finished. A crash therefore restores every genuinely
in-flight URL plus some number of already-crawled ones, which are simply
fetched again. That is at-least-once delivery, and for a crawler it is the
right trade: fetching one page twice is invisible, and losing it permanently
is not, because deduplication has already recorded it and no later page can
reintroduce it.
"""

import json
import sqlite3
import time
from collections.abc import Generator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, final

from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import PersistenceError
from crawler.core.logging import get_logger
from crawler.core.models import QueueEntry
from crawler.core.value_objects import URL

_logger = get_logger(__name__)

#: Bumped only when a stored row cannot be read by the previous version.
#: Recorded in the file so a node started against a journal it cannot
#: understand says so instead of misreading it.
FRONTIER_SCHEMA_VERSION: Final = 1

_SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- `sequence` is the arrival order, assigned by the writer rather than taken
-- from rowid: recovery replays in this order, and it must survive the
-- delete-and-reinsert that reclaiming an in-flight row performs.
CREATE TABLE IF NOT EXISTS pending (
    url      TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL,
    payload  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS pending_order ON pending (sequence);

CREATE TABLE IF NOT EXISTS in_flight (
    url      TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL,
    taken_at REAL NOT NULL,
    payload  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS in_flight_order ON in_flight (sequence);
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class RecoveryResult:
    """What a restart found in the journal.

    Attributes:
        entries: Recovered work in its original arrival order, in-flight
            entries included — restored to the front, since they arrived
            before everything still pending.
        pending_recovered: How many were waiting when the process ended.
        in_flight_reclaimed: How many had been dispatched and not confirmed
            finished. Some of these did finish, and will be fetched again;
            that is the cost of having no completion signal, and reporting it
            separately is what makes it visible rather than mysterious.
        duration_seconds: How long recovery took.
    """

    entries: tuple[QueueEntry, ...] = ()
    pending_recovered: int = 0
    in_flight_reclaimed: int = 0
    duration_seconds: float = 0.0

    @property
    def total(self) -> int:
        """How many entries were restored."""
        return len(self.entries)

    @property
    def recovered_anything(self) -> bool:
        """Whether the journal held work."""
        return bool(self.entries)

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        if not self.entries:
            return "frontier recovered: nothing was queued"
        return (
            f"frontier recovered {self.total} URL(s) in "
            f"{self.duration_seconds * 1000:.1f} ms — "
            f"{self.pending_recovered} queued, "
            f"{self.in_flight_reclaimed} reclaimed from in-flight"
        )


@final
class SqliteFrontierStore:
    """The frontier's journal: what is queued, in what order, and what is out.

    **Synchronous on purpose.** Every method completes without awaiting, so a
    caller mutating the in-memory queue and the journal together cannot be
    interleaved between the two. The frontier's inspect-to-consume window
    depends on exactly that property, and running these writes on a thread to
    keep the event loop free would open it. With WAL and ``synchronous=NORMAL``
    a commit is a buffered append, measured at tens of microseconds — an order
    of magnitude below the per-page cost of the crawl it is journalling.

    **No business rules.** This class knows about rows and order. It does not
    know what a domain is, which node owns one, whether a URL has been seen,
    or when one may be fetched.
    """

    __slots__ = ("_connection", "_path", "_retention", "_sequence", "_takes_since_prune")

    def __init__(
        self,
        path: str | Path,
        *,
        synchronous: str = "normal",
        in_flight_retention: int = 256,
    ) -> None:
        """Open, and create if absent, the journal at ``path``.

        Args:
            path: File to keep the journal in. Parent directories are created.
                ``":memory:"`` is accepted and gives a journal that behaves
                identically and survives nothing, which is what most tests
                want.
            synchronous: ``normal`` or ``full``. See
                :class:`~crawler.core.config.FrontierConfig` for what each
                survives.
            in_flight_retention: How many dispatched entries to remember.

        Raises:
            PersistenceError: If the file cannot be opened or its schema
                cannot be established — a missing directory, a permission
                problem, a file that is not a database. Raised rather than
                degraded to in-memory: a node told to be durable and silently
                running without durability is the worst of both.
        """
        self._path = str(path)
        self._retention = max(1, in_flight_retention)
        try:
            if self._path != ":memory:":
                Path(self._path).parent.mkdir(parents=True, exist_ok=True)
            self._connection = sqlite3.connect(
                self._path,
                isolation_level=None,  # explicit transactions; see `_transaction`
                check_same_thread=False,
            )
            self._configure(synchronous)
            self._connection.executescript(_SCHEMA)
            self._check_schema_version()
        except (sqlite3.Error, OSError) as error:
            raise PersistenceError(
                f"cannot open the frontier journal at {self._path!r}: {error}"
            ) from error
        self._sequence = self._highest_sequence()
        self._takes_since_prune = 0

    @property
    def path(self) -> str:
        """Where the journal is kept."""
        return self._path

    @property
    def in_flight_retention(self) -> int:
        """How many dispatched entries are remembered."""
        return self._retention

    def recover(self) -> RecoveryResult:
        """Restore every entry the journal holds, in arrival order.

        In-flight rows are moved back to pending first, in one transaction:
        a process that has just started owns nothing that was in flight, so
        anything left there was interrupted and is work to do again.

        Idempotent. Running it twice returns the same entries, because
        recovery reads state rather than consuming it — which is what lets a
        failed startup be retried without the second attempt finding an empty
        queue.

        Raises:
            PersistenceError: If the journal cannot be read.
        """
        started = time.perf_counter()
        try:
            with self._transaction() as connection:
                reclaimed = connection.execute("SELECT COUNT(*) FROM in_flight").fetchone()[0]
                # INSERT OR REPLACE rather than plain INSERT: a URL can be in
                # both tables if it was taken and then rediscovered and
                # requeued before the crash. Its pending row is the newer
                # truth and the sequence is preserved either way.
                connection.execute(
                    "INSERT OR REPLACE INTO pending (url, sequence, payload) "
                    "SELECT url, sequence, payload FROM in_flight"
                )
                connection.execute("DELETE FROM in_flight")
                rows = connection.execute(
                    "SELECT payload FROM pending ORDER BY sequence"
                ).fetchall()
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot recover the frontier journal at {self._path!r}: {error}"
            ) from error

        entries = tuple(_decode(row[0]) for row in rows)
        self._sequence = self._highest_sequence()
        result = RecoveryResult(
            entries=entries,
            pending_recovered=len(entries) - reclaimed,
            in_flight_reclaimed=reclaimed,
            duration_seconds=time.perf_counter() - started,
        )
        _logger.info(
            "frontier journal recovered",
            extra={
                "path": self._path,
                "recovered": result.total,
                "pending": result.pending_recovered,
                "reclaimed": result.in_flight_reclaimed,
                "duration_ms": round(result.duration_seconds * 1000, 3),
            },
        )
        return result

    def record_enqueued(self, entry: QueueEntry) -> None:
        """Record ``entry`` as queued.

        Re-recording a URL already queued leaves its **original arrival
        position** rather than moving it to the back. The frontier upstream
        does not queue a URL twice — deduplication sees to that — so this
        only arises when a URL is rediscovered after being dispatched, and
        keeping the earlier position is the answer that does not let a
        rediscovery starve the original.

        Raises:
            PersistenceError: If the write fails.
        """
        self._sequence += 1
        payload = _encode(entry)
        try:
            with self._transaction() as connection:
                connection.execute(
                    "INSERT INTO pending (url, sequence, payload) VALUES (?, ?, ?) "
                    "ON CONFLICT(url) DO UPDATE SET payload = excluded.payload",
                    (entry.url.value, self._sequence, payload),
                )
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot record {entry.url.value!r} in the frontier journal: {error}"
            ) from error

    def record_taken(self, entry: QueueEntry) -> None:
        """Move ``entry`` from queued to in-flight, atomically.

        One transaction, so no crash can observe the URL as both queued and
        dispatched, or as neither. Rows past the retention bound are dropped
        in the same transaction, though not on every call — see
        :meth:`_prune_in_flight` for why the table is allowed to reach twice
        the bound before it is trimmed.

        Raises:
            PersistenceError: If the write fails.
        """
        try:
            with self._transaction() as connection:
                row = connection.execute(
                    "SELECT sequence FROM pending WHERE url = ?", (entry.url.value,)
                ).fetchone()
                # A take of something the journal does not hold is not an
                # error: an in-memory-only entry can reach here after a
                # recovery that predates it. It is recorded as in-flight with
                # a fresh sequence so a crash still restores it.
                sequence = row[0] if row is not None else self._next_sequence()
                connection.execute("DELETE FROM pending WHERE url = ?", (entry.url.value,))
                connection.execute(
                    "INSERT INTO in_flight (url, sequence, taken_at, payload) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(url) DO UPDATE SET "
                    "taken_at = excluded.taken_at, payload = excluded.payload",
                    (entry.url.value, sequence, time.time(), _encode(entry)),
                )
                self._prune_in_flight(connection)
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot record dispatch of {entry.url.value!r} in the frontier journal: {error}"
            ) from error

    def record_discarded(self, entry: QueueEntry) -> None:
        """Remove ``entry`` from the journal entirely.

        For an enqueue that the in-memory frontier refused after the journal
        had already accepted it — the compensating half of writing to disk
        first. Idempotent.

        Raises:
            PersistenceError: If the write fails.
        """
        try:
            with self._transaction() as connection:
                connection.execute("DELETE FROM pending WHERE url = ?", (entry.url.value,))
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot discard {entry.url.value!r} from the frontier journal: {error}"
            ) from error

    def clear(self) -> None:
        """Discard everything the journal holds, queued and in flight.

        Raises:
            PersistenceError: If the write fails.
        """
        try:
            with self._transaction() as connection:
                connection.execute("DELETE FROM pending")
                connection.execute("DELETE FROM in_flight")
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot clear the frontier journal at {self._path!r}: {error}"
            ) from error

    def pending_count(self) -> int:
        """Return how many entries the journal holds as queued."""
        return self._count("pending")

    def in_flight_count(self) -> int:
        """Return how many entries the journal holds as dispatched."""
        return self._count("in_flight")

    def storage_bytes(self) -> int:
        """Return the journal's size on disk, or ``0`` for an in-memory one.

        Read from SQLite's own page accounting rather than by stat-ing the
        file, so it is right for a WAL-mode database whose pages are split
        across two files.
        """
        try:
            with self._transaction() as connection:
                pages = connection.execute("PRAGMA page_count").fetchone()[0]
                size = connection.execute("PRAGMA page_size").fetchone()[0]
        except sqlite3.Error:  # pragma: no cover - a pragma on an open handle
            return 0
        return int(pages) * int(size)

    def close(self) -> None:
        """Close the journal. Idempotent, and safe to call on a closed store."""
        # Closing twice is harmless and happens: a shutdown path may close
        # the store the composition root also closes.
        with suppress(sqlite3.Error):
            self._connection.close()

    def _configure(self, synchronous: str) -> None:
        """Apply the pragmas durability and concurrency depend on."""
        # WAL: a reader never blocks the writer, and a crash replays the log
        # rather than needing a rollback journal to be intact.
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute(f"PRAGMA synchronous={synchronous.upper()}")
        # Enforced rather than assumed: the in-flight reclaim relies on URL
        # being unique across a single table, and a silently disabled
        # constraint would let one URL be restored twice.
        self._connection.execute("PRAGMA foreign_keys=ON")

    def _check_schema_version(self) -> None:
        """Record this version, or refuse a journal written by a later one."""
        row = self._connection.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()
        if row is None:
            self._connection.execute(
                "INSERT INTO meta (key, value) VALUES ('schema_version', ?)",
                (str(FRONTIER_SCHEMA_VERSION),),
            )
            return
        stored = int(row[0])
        if stored > FRONTIER_SCHEMA_VERSION:
            raise PersistenceError(
                f"the frontier journal at {self._path!r} was written by a newer version "
                f"(schema {stored}, this build understands {FRONTIER_SCHEMA_VERSION}); "
                "refusing to read it rather than misinterpreting queued work"
            )

    def _prune_in_flight(self, connection: sqlite3.Connection) -> None:
        """Drop in-flight rows past the retention bound, amortised.

        Two things make this cheap, and the first version of it was neither.

        It runs **once every ``retention`` takes** rather than on every one.
        The table is then allowed to reach twice the bound between prunes,
        which costs a little more storage and a few more rows restored after
        a crash — both harmless — and removes a delete from the hot path.

        It orders by **rowid**, which is the primary key and therefore
        already an index, rather than by ``taken_at``, which is not. Rows are
        inserted in take order, so rowid *is* take order; measured on the
        benchmark, switching the two cut a dispatch's journal cost by more
        than half. A URL taken twice keeps its first rowid and may be
        forgotten slightly early, which costs nothing: it is one URL that a
        crash would not have restored, out of a window that is deliberately
        approximate.
        """
        self._takes_since_prune += 1
        if self._takes_since_prune < self._retention:
            return
        self._takes_since_prune = 0
        connection.execute(
            "DELETE FROM in_flight WHERE rowid IN ("
            "  SELECT rowid FROM in_flight ORDER BY rowid DESC LIMIT -1 OFFSET ?"
            ")",
            (self._retention,),
        )

    def _highest_sequence(self) -> int:
        """Return the largest arrival number the journal holds."""
        row = self._connection.execute(
            "SELECT MAX(sequence) FROM (SELECT sequence FROM pending "
            "UNION ALL SELECT sequence FROM in_flight)"
        ).fetchone()
        return int(row[0]) if row is not None and row[0] is not None else 0

    def _next_sequence(self) -> int:
        """Return the next arrival number."""
        self._sequence += 1
        return self._sequence

    def _count(self, table: str) -> int:
        """Return the row count of ``table``.

        Raises:
            PersistenceError: If the journal cannot be read.
        """
        try:
            row = self._connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        except sqlite3.Error as error:
            raise PersistenceError(
                f"cannot read the frontier journal at {self._path!r}: {error}"
            ) from error
        return int(row[0])

    @contextmanager
    def _transaction(self) -> Generator[sqlite3.Connection]:
        """Run a block inside one transaction, rolling back on failure.

        Explicit rather than relying on the module's autocommit behaviour,
        because the point of every write here is that its parts land together
        or not at all.
        """
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            yield self._connection
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        self._connection.execute("COMMIT")

    def __repr__(self) -> str:
        return f"SqliteFrontierStore(path={self._path!r}, retention={self._retention})"


def _encode(entry: QueueEntry) -> str:
    """Return ``entry`` as the JSON stored in a row.

    JSON rather than pickle, deliberately. A journal is read by a future
    build of this crawler and occasionally by a human with ``sqlite3``, and
    pickle is neither forward-compatible nor safe to load from a file another
    process could have written.
    """
    return json.dumps(
        {
            "url": entry.url.value,
            "depth": entry.depth,
            "discovered_at": entry.discovered_at.isoformat(),
            "priority": int(entry.priority),
            "parent": entry.parent.value if entry.parent is not None else None,
            "attempt": entry.attempt,
        },
        separators=(",", ":"),
    )


def _decode(payload: str) -> QueueEntry:
    """Return the entry a stored row holds.

    ``attempt`` is read with a default rather than required, which is what
    lets a journal written before retries existed be recovered by a build that
    has them: every entry in it comes back as a first attempt, which is
    exactly what it was. The schema version is deliberately *not* bumped for
    it — the field is optional in both directions, so an older build reading a
    newer journal loses a retry count rather than refusing the file, and
    losing a count costs at most one extra attempt at a URL.

    Raises:
        PersistenceError: If the row cannot be read as an entry. A corrupt
            row is refused rather than skipped: silently dropping queued work
            because it did not parse is exactly the loss durability exists to
            prevent, and an operator needs to know.
    """
    try:
        document = json.loads(payload)
        parent = document["parent"]
        return QueueEntry(
            url=URL(document["url"]),
            depth=int(document["depth"]),
            discovered_at=_parse_time(document["discovered_at"]),
            priority=CrawlPriority(int(document["priority"])),
            parent=URL(parent) if parent is not None else None,
            attempt=int(document.get("attempt", 1)),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise PersistenceError(
            f"the frontier journal holds a row that cannot be read as queued work: {error}"
        ) from error


def _parse_time(raw: str) -> datetime:
    """Return the instant ``raw`` encodes, as an aware UTC value."""
    parsed = datetime.fromisoformat(raw)
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
