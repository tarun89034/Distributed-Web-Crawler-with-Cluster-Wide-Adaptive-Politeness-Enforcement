"""Regenerate the ring-visualizer golden files in ``tests/golden/``.

Run after an intentional change to rendering, then review the diff::

    uv run python scripts/render_ring_golden.py

The fixtures here must stay in step with ``tests/test_ring_visualizer.py``;
both build the same two-node, three-replica ring.
"""

from pathlib import Path

from crawler.core.config import LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import NodeID
from crawler.infrastructure.hashing import ConsistentHashRing
from crawler.presentation.status import RingVisualizer

GOLDEN_DIR = Path(__file__).resolve().parent.parent / "tests" / "golden"

_logger = get_logger("scripts.render_ring_golden")


def build_visualizer() -> RingVisualizer:
    """Return a visualizer over the canonical two-node fixture ring."""
    ring = ConsistentHashRing(virtual_nodes_per_node=3)
    ring.add_node(NodeID("node-00"))
    ring.add_node(NodeID("node-01"))
    return RingVisualizer(ring.snapshot())


def main() -> None:
    """Write every golden file, logging each path written."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    visualizer = build_visualizer()
    empty = RingVisualizer(ConsistentHashRing().snapshot())

    renderings = {
        "ring_pretty.txt": visualizer.pretty(max_entries=4),
        "ring_compact.txt": visualizer.compact(),
        "ring_summary.txt": visualizer.summary(),
        "ring_empty.txt": empty.pretty(),
    }
    for name, content in renderings.items():
        path = GOLDEN_DIR / name
        # newline="" keeps LF endings on Windows so goldens stay portable.
        path.write_text(content, encoding="utf-8", newline="")
        _logger.info("wrote %s (%d chars)", path, len(content))


if __name__ == "__main__":
    main()
