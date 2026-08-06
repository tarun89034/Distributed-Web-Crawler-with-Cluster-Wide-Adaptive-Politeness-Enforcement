"""Models for one fetch: the request context and the response.

The two are deliberately separate. :class:`FetchContext` describes *what was
asked for and under what circumstances*; :class:`FetchResult` describes
*what came back*. A context exists before a request is made and survives an
attempt that produces no result at all, so folding its fields into the
result would lose them exactly when they matter.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Self
from uuid import UUID, uuid4

from crawler.core.exceptions import ValidationError
from crawler.core.models.frontier import QueueEntry
from crawler.core.value_objects import URL, DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchContext:
    """Everything known about a fetch request before it is issued.

    Carries the work item plus the circumstances of this particular attempt,
    so a fetcher receives request metadata as data rather than having to
    reconstruct it or accept it as loose arguments.

    Attributes:
        entry: The queued work item being fetched.
        scheduled_at: When the scheduler selected this entry for dispatch.
            Fixed for the life of the work item.
        dispatch_started_at: When *this attempt* began. Equal to
            ``scheduled_at`` for a first attempt dispatched immediately; a
            later attempt keeps the original ``scheduled_at`` and moves this,
            so the two together give both total age and this attempt's age.
        request_id: Identity of this attempt, generated per context.
        attempt_number: 1-based. Always ``1`` today — nothing retries yet —
            and the field exists so a retry carries its own count rather
            than being indistinguishable from a first try.

    Raises:
        ValidationError: If ``attempt_number`` is below 1.
    """

    entry: QueueEntry
    scheduled_at: datetime
    dispatch_started_at: datetime
    request_id: UUID = field(default_factory=uuid4)
    attempt_number: int = 1

    def __post_init__(self) -> None:
        if self.attempt_number < 1:
            raise ValidationError(f"attempt_number must be >= 1, got {self.attempt_number}")

    @classmethod
    def for_entry(cls, entry: QueueEntry, *, now: datetime, attempt_number: int = 1) -> Self:
        """Return a context for ``entry`` dispatched at ``now``.

        The common case: a first attempt going out as soon as it is chosen,
        so scheduling and dispatch share an instant.
        """
        return cls(
            entry=entry,
            scheduled_at=now,
            dispatch_started_at=now,
            attempt_number=attempt_number,
        )

    @classmethod
    def for_url(cls, url: URL, *, now: datetime) -> Self:
        """Return a context for ``url``, which was never queued.

        For the fetches the crawl does not schedule. ``robots.txt`` is the
        only one today: it is retrieved on demand when a host is first
        considered, so no frontier ever held it and no scheduler ever chose
        it.

        The queue entry is **synthesised**, and that is the honest way round.
        The alternative is a second fetch method on the port taking a bare
        URL, which would mean every future concern the context carries —
        retries, deadlines, budgets — having to be added to two signatures and
        kept agreed between them. Manufacturing the entry keeps one way to
        describe a request, and confines the manufacturing to these four lines
        rather than scattering it across the callers that need it.

        Depth is ``0`` because ``robots.txt`` was not discovered from anything,
        and the priority is the default because nothing selects on it: a
        context built here goes straight to a fetcher without passing a
        frontier or a gate.
        """
        return cls(
            entry=QueueEntry(url=url, depth=0, discovered_at=now),
            scheduled_at=now,
            dispatch_started_at=now,
        )

    @property
    def url(self) -> URL:
        """The URL to fetch."""
        return self.entry.url

    @property
    def domain(self) -> DomainName:
        """The domain being contacted."""
        return self.entry.domain

    @property
    def is_retry(self) -> bool:
        """Whether this is a repeat attempt rather than the first."""
        return self.attempt_number > 1


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchResult:
    """The outcome of retrieving one URL.

    The body is **raw bytes**, deliberately undecoded. Choosing a character
    encoding needs the ``Content-Type`` charset, a ``<meta>`` declaration,
    and sometimes a BOM or statistical guess — that is parsing work, and it
    belongs to the parser milestone. Handing over bytes keeps the fetcher
    honest about what it actually received.

    Attributes:
        requested_url: The URL asked for, before any redirect.
        final_url: The URL the response actually came from. Equal to
            ``requested_url`` when nothing redirected.
        status_code: HTTP status of the final response.
        headers: Response headers of the final response, with lower-cased
            names. Use :meth:`header` rather than indexing, since HTTP header
            names are case-insensitive.
        body: Raw response bytes, after transparent decompression.
        content_type: The raw ``Content-Type`` header value, charset and all,
            or ``None`` when the server sent none.
        content_length: Size of ``body`` in bytes. This is the decoded size
            actually held in memory, which differs from the
            ``Content-Length`` header whenever the response was compressed.
        elapsed_seconds: Wall-clock time from request start to body complete.
        fetched_at: UTC time at which the response completed.
        redirect_count: Number of redirects followed to reach ``final_url``.
    """

    requested_url: URL
    final_url: URL
    status_code: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes
    content_type: str | None
    content_length: int
    elapsed_seconds: float
    fetched_at: datetime
    redirect_count: int = 0

    def __post_init__(self) -> None:
        # Wrapping on construction means the result is immutable whatever the
        # caller passed in, rather than immutable by convention.
        object.__setattr__(
            self,
            "headers",
            MappingProxyType({name.lower(): value for name, value in self.headers.items()}),
        )

    def header(self, name: str) -> str | None:
        """Return the response header ``name``, matched case-insensitively."""
        return self.headers.get(name.lower())

    @property
    def was_redirected(self) -> bool:
        """Whether reaching the response required following a redirect."""
        return self.redirect_count > 0

    @property
    def is_success(self) -> bool:
        """Whether the status is in the 2xx range."""
        return 200 <= self.status_code < 300

    @property
    def is_client_error(self) -> bool:
        """Whether the status is in the 4xx range."""
        return 400 <= self.status_code < 500

    @property
    def is_server_error(self) -> bool:
        """Whether the status is in the 5xx range."""
        return 500 <= self.status_code < 600
