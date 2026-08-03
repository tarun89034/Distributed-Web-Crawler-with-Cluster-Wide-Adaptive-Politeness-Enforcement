"""Application layer: orchestration of the domain through ports.

Services in this layer receive their collaborators — repository and gateway
protocols from ``crawler.core.interfaces`` — via constructor injection. They
never construct adapters themselves; wiring happens in ``crawler.bootstrap``.
"""
