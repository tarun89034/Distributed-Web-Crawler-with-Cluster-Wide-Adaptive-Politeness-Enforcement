"""Normalisation of raw Redis responses into text.

redis-py returns ``bytes`` or ``str`` depending on the client's
``decode_responses`` setting, which is a runtime flag the type checker cannot
see. Rather than casting the difference away, these helpers accept either —
so a provider built without decoding (a test client, a shared client from
elsewhere) still yields correct results instead of ``bytes`` leaking into a
JSON decoder.
"""

from collections.abc import Iterable

from crawler.core.exceptions import PersistenceError


def as_text(value: bytes | str | None) -> str | None:
    """Return ``value`` as text, or ``None`` when the key was absent.

    Raises:
        PersistenceError: If stored bytes are not valid UTF-8.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PersistenceError(f"stored value is not valid UTF-8: {exc}") from exc


def as_required_text(value: bytes | str) -> str:
    """Return ``value`` as text, for responses that cannot be ``None``.

    Raises:
        PersistenceError: If stored bytes are not valid UTF-8.
    """
    text = as_text(value)
    if text is None:  # pragma: no cover - defensive; input is non-optional
        raise PersistenceError("expected a value, got none")
    return text


def as_text_list(values: Iterable[bytes | str | None]) -> list[str | None]:
    """Return each element of ``values`` as text, preserving ``None`` holes."""
    return [as_text(value) for value in values]


def as_text_tuple(values: Iterable[bytes | str]) -> tuple[str, ...]:
    """Return every element of ``values`` as text."""
    return tuple(as_required_text(value) for value in values)
