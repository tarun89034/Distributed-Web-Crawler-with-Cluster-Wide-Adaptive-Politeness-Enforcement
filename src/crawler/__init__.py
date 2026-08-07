"""Distributed web crawler.

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting. This package follows a layered,
hexagonal architecture:

- ``crawler.core`` — pure domain: models, value objects, events, ports.
- ``crawler.application`` — services orchestrating the domain via ports.
- ``crawler.infrastructure`` — adapters implementing the ports.
- ``crawler.presentation`` — CLI and status surfaces.
- ``crawler.bootstrap`` — the composition root wiring everything together.
"""

#: The single source of the project's version. ``pyproject.toml`` declares
#: its version dynamic and reads this line, so the package metadata and
#: ``crawler --version`` cannot disagree.
__version__ = "1.1.0"
