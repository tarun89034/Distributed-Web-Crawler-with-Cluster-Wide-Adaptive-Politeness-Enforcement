"""Status surface.

Currently exposes ring visualization for debugging; node liveness and
frontier depth join it in later milestones via the ``StatusReporter`` port.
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
