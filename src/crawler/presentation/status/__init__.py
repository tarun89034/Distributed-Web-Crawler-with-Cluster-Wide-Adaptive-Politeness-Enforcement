"""Status surface.

Exposes ring visualization for debugging. Node liveness and frontier depth
are reported through the operational endpoints in
``infrastructure/observability`` rather than here, since an operator asks for
them over HTTP and a human asks for the ring on a terminal.
"""

from crawler.presentation.status.ring_visualizer import (
    DEFAULT_HASH_SPACE_SIZE,
    RingIssue,
    RingIssueKind,
    RingStatistics,
    RingVisualizer,
)

__all__ = [
    "DEFAULT_HASH_SPACE_SIZE",
    "RingIssue",
    "RingIssueKind",
    "RingStatistics",
    "RingVisualizer",
]
