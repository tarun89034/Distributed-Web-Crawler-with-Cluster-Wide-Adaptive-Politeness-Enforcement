"""Time as an injected dependency.

Every component that needs the current time takes a :data:`Clock` rather
than calling :func:`datetime.now` itself. Rate limiting is defined entirely
in terms of elapsed time, so a hard-coded clock would make it testable only
by sleeping — which is slow and flaky. With the clock injected, a test can
advance time by an exact amount and assert exact token counts.
"""

from collections.abc import Callable
from datetime import UTC, datetime

#: Returns the current time. Implementations must return timezone-aware
#: values; the crawler works in UTC throughout.
type Clock = Callable[[], datetime]


def system_clock() -> datetime:
    """Return the current UTC time.

    The default :data:`Clock` for production wiring. Algorithms never call
    this directly — the composition root passes it in.
    """
    return datetime.now(UTC)
