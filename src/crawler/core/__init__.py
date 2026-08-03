"""Core layer: the dependency-free heart of the crawler.

Everything in this package is pure Python with no third-party imports and no
knowledge of Redis, HTTP, or any other infrastructure. Outer layers depend on
``core``; ``core`` depends on nothing above it.
"""
