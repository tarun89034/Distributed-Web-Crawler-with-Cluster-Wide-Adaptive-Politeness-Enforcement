"""Raw configuration sources.

A :class:`ConfigSource` yields raw strings by key; the loader turns them into
typed, validated dataclasses. Keeping the source pluggable makes configuration
trivially testable (see :class:`MappingConfigSource`) and confines environment
access to a single class.
"""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol


class ConfigSource(Protocol):
    """Read-only provider of raw string configuration values."""

    def get(self, key: str) -> str | None:
        """Return the raw value for ``key``, or ``None`` if it is not set."""
        ...


class EnvironmentConfigSource:
    """Configuration source backed by process environment variables.

    This class is the only place in the codebase that reads ``os.environ``.
    """

    def get(self, key: str) -> str | None:
        """Return the environment variable ``key``, or ``None`` if unset."""
        return os.environ.get(key)


@dataclass(frozen=True, slots=True)
class MappingConfigSource:
    """Configuration source backed by an in-memory mapping, used in tests."""

    values: Mapping[str, str]

    def get(self, key: str) -> str | None:
        """Return the mapped value for ``key``, or ``None`` if absent."""
        return self.values.get(key)
