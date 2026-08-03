"""Composition root: the single place where the object graph is assembled."""

from crawler.bootstrap.composition import CompositionRoot, build_composition_root

__all__ = [
    "CompositionRoot",
    "build_composition_root",
]
