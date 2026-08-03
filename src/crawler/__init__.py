"""Distributed web crawler.

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting. This package follows a layered,
hexagonal architecture:

- ``crawler.core`` — pure domain: models, value objects, events, ports.
- ``crawler.application`` — services orchestrating the domain via ports.
- ``crawler.infrastructure`` — adapters implementing the ports (later milestones).
- ``crawler.presentation`` — CLI and status surfaces.
- ``crawler.bootstrap`` — the composition root wiring everything together.
"""

__version__ = "0.1.0"
