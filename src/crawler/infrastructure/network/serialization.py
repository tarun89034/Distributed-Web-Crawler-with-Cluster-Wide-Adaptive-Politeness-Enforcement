"""Wire codec for :class:`ForwardingEnvelope`.

This is the same versioned-JSON contract the coordination store uses
(:mod:`crawler.infrastructure.persistence.serialization`), applied to a
different boundary: compact JSON with sorted keys, a ``v`` field on every
payload, readers that reject versions they do not recognise, and timestamps
that must be timezone-aware to be encoded at all. The schema version is
*imported* rather than restated, so a cluster speaks one payload version
whether the bytes are being stored or transmitted.

What differs is the exception raised. A malformed envelope arriving over the
network is a transport fault, not a storage fault, and the receiving node has
to answer it with a status code. Raising ``PersistenceError`` here would have
the forwarding endpoint reporting a database problem for a bad request, and
would put a persistence exception on a path that touches no store.

JSON rather than pickle, for the same reason as the store: these bytes cross
a socket from another machine and must never be able to execute code on load.
"""

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, final

from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import EnvelopeFormatError, ValidationError
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.value_objects import URL, EnvelopeID, NodeID
from crawler.infrastructure.persistence.serialization import SCHEMA_VERSION

#: The payload version stamped on every envelope. Shared with the stored
#: coordination payloads deliberately — see the module docstring.
ENVELOPE_SCHEMA_VERSION: Final = SCHEMA_VERSION

_VERSION_FIELD: Final = "v"

#: Content type of the request body carrying an envelope.
CONTENT_TYPE: Final = "application/json"

_ENCODING: Final = "utf-8"


@final
class EnvelopeSerializer:
    """Encodes and decodes envelopes for transmission.

    Stateless, so one instance is shared by the client and the server. It is
    a class rather than two functions because it is a port-shaped thing: the
    server and client both take "something that can encode and decode an
    envelope", and a different wire format would be a different object rather
    than an edit here.
    """

    __slots__ = ()

    def encode(self, envelope: ForwardingEnvelope) -> bytes:
        """Return ``envelope`` as a UTF-8 JSON document.

        Raises:
            EnvelopeFormatError: If a timestamp is naive, or metadata holds a
                value that is not a string.
        """
        entry = envelope.entry
        payload: dict[str, Any] = {
            _VERSION_FIELD: ENVELOPE_SCHEMA_VERSION,
            "envelope_id": str(envelope.envelope_id),
            "destination_node": envelope.destination_node.value,
            "created_at": _encode_timestamp(envelope.created_at, "envelope.created_at"),
            "entry": {
                "url": entry.url.value,
                "depth": entry.depth,
                "discovered_at": _encode_timestamp(
                    entry.discovered_at, "envelope.entry.discovered_at"
                ),
                "priority": entry.priority.name,
                "parent": entry.parent.value if entry.parent is not None else None,
            },
            "metadata": _encode_metadata(envelope.metadata),
        }
        # separators: no incidental whitespace on the wire. sort_keys: equal
        # envelopes produce identical bytes, which keeps payloads comparable
        # in tests and in a packet capture.
        return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode(_ENCODING)

    def decode(self, raw: bytes) -> ForwardingEnvelope:
        """Return the envelope encoded in ``raw``.

        Every field is validated before a model is constructed, and the value
        objects validate again on construction. A payload from another machine
        is untrusted input: it may be truncated, from a newer release, or not
        an envelope at all.

        Raises:
            EnvelopeFormatError: If the payload is not UTF-8 JSON, is of an
                unrecognised schema version, is missing a field, or holds a
                value the domain rejects.
        """
        payload = _loads(raw)
        entry_payload = _require_object(payload, "entry")
        try:
            entry = QueueEntry(
                url=URL(_require_str(entry_payload, "url", "entry.url")),
                depth=_require_int(entry_payload, "depth", "entry.depth"),
                discovered_at=_decode_timestamp(
                    entry_payload, "discovered_at", "entry.discovered_at"
                ),
                priority=_decode_priority(entry_payload),
                parent=_decode_parent(entry_payload),
            )
            return ForwardingEnvelope(
                destination_node=NodeID(_require_str(payload, "destination_node")),
                entry=entry,
                envelope_id=EnvelopeID.parse(_require_str(payload, "envelope_id")),
                created_at=_decode_timestamp(payload, "created_at"),
                metadata=_decode_metadata(payload),
            )
        except ValidationError as exc:
            raise EnvelopeFormatError(f"envelope holds an invalid value: {exc.message}") from exc

    def __repr__(self) -> str:
        return f"EnvelopeSerializer(version={ENVELOPE_SCHEMA_VERSION})"


def _loads(raw: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(raw.decode(_ENCODING))
    except UnicodeDecodeError as exc:
        raise EnvelopeFormatError(f"envelope is not valid {_ENCODING}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise EnvelopeFormatError(f"envelope is not valid JSON: {exc}") from exc
    if not isinstance(decoded, dict):
        raise EnvelopeFormatError(f"envelope is not a JSON object, got {type(decoded).__name__}")
    payload: dict[str, Any] = decoded
    version = payload.get(_VERSION_FIELD)
    if version != ENVELOPE_SCHEMA_VERSION:
        raise EnvelopeFormatError(
            f"envelope has unsupported schema version {version!r}, "
            f"expected {ENVELOPE_SCHEMA_VERSION}"
        )
    return payload


def _encode_metadata(metadata: Mapping[str, str]) -> dict[str, str]:
    # The model wraps metadata in a MappingProxyType, so this reads it as a
    # Mapping rather than a dict. The values still need checking: the model
    # copies whatever it was handed without inspecting the value types.
    encoded: dict[str, str] = {}
    for key, value in metadata.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise EnvelopeFormatError(
                f"envelope metadata must be string to string, got {key!r}: {value!r}"
            )
        encoded[key] = value
    return encoded


def _decode_metadata(payload: dict[str, Any]) -> dict[str, str]:
    raw = payload.get("metadata", {})
    if not isinstance(raw, dict):
        raise EnvelopeFormatError(f"envelope field 'metadata' must be an object, got {raw!r}")
    metadata: dict[str, str] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise EnvelopeFormatError(
                f"envelope metadata must be string to string, got {key!r}: {value!r}"
            )
        metadata[key] = value
    return metadata


def _decode_priority(payload: dict[str, Any]) -> CrawlPriority:
    name = _require_str(payload, "priority", "entry.priority")
    try:
        return CrawlPriority[name]
    except KeyError as exc:
        raise EnvelopeFormatError(f"envelope has unknown priority {name!r}") from exc


def _decode_parent(payload: dict[str, Any]) -> URL | None:
    parent = payload.get("parent")
    if parent is None:
        return None
    if not isinstance(parent, str):
        raise EnvelopeFormatError(f"envelope field 'entry.parent' must be a string, got {parent!r}")
    return URL(parent)


def _encode_timestamp(moment: datetime, field: str) -> str:
    if moment.tzinfo is None:
        raise EnvelopeFormatError(
            f"{field} must be timezone-aware to be transmitted; naive datetimes are "
            "ambiguous across nodes in different zones"
        )
    return moment.astimezone(UTC).isoformat()


def _decode_timestamp(payload: dict[str, Any], key: str, label: str | None = None) -> datetime:
    name = label or key
    raw = _require_str(payload, key, name)
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise EnvelopeFormatError(f"envelope has unparsable {name}: {raw!r}") from exc
    if moment.tzinfo is None:
        raise EnvelopeFormatError(f"envelope has a naive {name}: {raw!r}")
    return moment.astimezone(UTC)


def _require_object(payload: dict[str, Any], key: str) -> dict[str, Any]:
    value = payload.get(key)
    if not isinstance(value, dict):
        raise EnvelopeFormatError(f"envelope field {key!r} must be an object, got {value!r}")
    nested: dict[str, Any] = value
    return nested


def _require_str(payload: dict[str, Any], key: str, label: str | None = None) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise EnvelopeFormatError(
            f"envelope field {label or key!r} must be a string, got {value!r}"
        )
    return value


def _require_int(payload: dict[str, Any], key: str, label: str | None = None) -> int:
    value = payload.get(key)
    # bool is a subclass of int; a transmitted `true` is corruption, not a depth.
    if not isinstance(value, int) or isinstance(value, bool):
        raise EnvelopeFormatError(
            f"envelope field {label or key!r} must be an integer, got {value!r}"
        )
    return value
