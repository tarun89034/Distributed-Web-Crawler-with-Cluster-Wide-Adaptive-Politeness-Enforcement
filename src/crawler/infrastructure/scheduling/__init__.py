"""Scheduling adapters.

Holds the in-memory :class:`~crawler.core.interfaces.Frontier`
implementation. The politeness-aware ``Scheduler`` adapter, which gates
*when* a dispatched entry may proceed, arrives with the rate-limiting
milestone.
"""

from crawler.infrastructure.scheduling.local_frontier import LocalFrontier

__all__ = ["LocalFrontier"]
