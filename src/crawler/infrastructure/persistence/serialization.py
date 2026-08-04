"""JSON codecs for coordination state.

Serialization lives entirely in infrastructure: core models carry no
``to_json``/``from_json`` and know nothing about how they are stored, so the
wire format can change without touching the domain.

JSON is used rather than pickle — the stored bytes are read by every node in
the cluster, are inspectable with ``redis-cli``, and must never be able to
execute code on load.

Every payload carries a ``v`` field. Readers reject versions they do not
understand instead of silently misreading a future format.
"""

import json
from datetime import UTC, datetime
from typing import Any, Final

from crawler.core.domain import NodeStatus
from crawler.core.exceptions import PersistenceError, ValidationError
from crawler.core.models import UNKNOWN_VERSION, Heartbeat, RateState
from crawler.core.value_objects import DomainName, NodeID

SCHEMA_VERSION: Final = 1

_VERSION_FIELD: Final = "v"


def encode_heartbeat(heartbeat: Heartbeat) -> str:
    """Return ``heartbeat`` as a compact JSON document.

    Raises:
        PersistenceError: If ``sent_at`` is not timezone-aware.
    """
    return _dumps(
        {
            _VERSION_FIELD: SCHEMA_VERSION,
            "node_id": heartbeat.node_id.value,
            "sequence": heartbeat.sequence,
            "sent_at": _encode_timestamp(heartbeat.sent_at, "heartbeat.sent_at"),
            "status": heartbeat.status.value,
            "version": heartbeat.version,
        }
    )


def decode_heartbeat(raw: str) -> Heartbeat:
    """Return the :class:`Heartbeat` encoded in ``raw``.

    ``status`` and ``version`` are optional on read while the rest are
    required, and the asymmetry is deliberate. They were added after the
    format shipped, so a cluster mid-upgrade contains heartbeats written
    without them; a node that refused those would report its older peers as
    absent for the duration of the rollout, which is precisely the false
    alarm this layer exists to avoid. Absent values decode to the model's
    defaults, and the schema version is *not* bumped: adding optional fields
    keeps old readers working too, since they ignore what they do not know.

    A value that is present but malformed is still rejected. Tolerating an
    absent field is a compatibility decision; tolerating a corrupt one would
    be misreading the format.

    Raises:
        PersistenceError: If the payload is malformed, of an unknown schema
            version, or contains values the domain rejects.
    """
    payload = _loads(raw, "heartbeat")
    try:
        return Heartbeat(
            node_id=NodeID(_require_str(payload, "node_id", "heartbeat")),
            sequence=_require_int(payload, "sequence", "heartbeat"),
            sent_at=_decode_timestamp(payload, "sent_at", "heartbeat"),
            status=_decode_node_status(payload),
            version=_optional_str(payload, "version", "heartbeat", UNKNOWN_VERSION),
        )
    except ValidationError as exc:
        raise PersistenceError(f"stored heartbeat holds an invalid value: {exc.message}") from exc


def _decode_node_status(payload: dict[str, Any]) -> NodeStatus:
    """Return the node status in ``payload``, defaulting when absent."""
    raw = payload.get("status")
    if raw is None:
        return NodeStatus.ACTIVE
    if not isinstance(raw, str):
        raise PersistenceError(f"stored heartbeat field 'status' must be a string, got {raw!r}")
    try:
        return NodeStatus(raw)
    except ValueError as exc:
        raise PersistenceError(f"stored heartbeat has unknown status {raw!r}") from exc


def _optional_str(payload: dict[str, Any], field: str, what: str, default: str) -> str:
    """Return a string field, or ``default`` when it is absent."""
    value = payload.get(field)
    if value is None:
        return default
    if not isinstance(value, str):
        raise PersistenceError(f"stored {what} field {field!r} must be a string, got {value!r}")
    return value


def encode_rate_state(state: RateState) -> str:
    """Return ``state`` as a compact JSON document.

    Raises:
        PersistenceError: If ``last_refill_at`` is not timezone-aware.
    """
    return _dumps(
        {
            _VERSION_FIELD: SCHEMA_VERSION,
            "domain": state.domain.value,
            "tokens": state.tokens,
            "last_refill_at": _encode_timestamp(state.last_refill_at, "rate_state.last_refill_at"),
        }
    )


def decode_rate_state(raw: str) -> RateState:
    """Return the :class:`RateState` encoded in ``raw``.

    Raises:
        PersistenceError: If the payload is malformed, of an unknown schema
            version, or contains values the domain rejects.
    """
    payload = _loads(raw, "rate state")
    try:
        return RateState(
            domain=DomainName(_require_str(payload, "domain", "rate state")),
            tokens=_require_float(payload, "tokens", "rate state"),
            last_refill_at=_decode_timestamp(payload, "last_refill_at", "rate state"),
        )
    except ValidationError as exc:
        raise PersistenceError(f"stored rate state holds an invalid value: {exc.message}") from exc


def _dumps(payload: dict[str, Any]) -> str:
    # separators: no incidental whitespace; sort_keys: byte-identical output
    # for equal input, which keeps stored values diffable and testable.
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _loads(raw: str, what: str) -> dict[str, Any]:
    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PersistenceError(f"stored {what} is not valid JSON: {exc}") from exc
    if not isinstance(decoded, dict):
        raise PersistenceError(f"stored {what} is not a JSON object, got {type(decoded).__name__}")
    payload: dict[str, Any] = decoded
    version = payload.get(_VERSION_FIELD)
    if version != SCHEMA_VERSION:
        raise PersistenceError(
            f"stored {what} has unsupported schema version {version!r}, expected {SCHEMA_VERSION}"
        )
    return payload


def _encode_timestamp(moment: datetime, field: str) -> str:
    if moment.tzinfo is None:
        raise PersistenceError(
            f"{field} must be timezone-aware to be stored; naive datetimes are "
            "ambiguous across nodes in different zones"
        )
    return moment.astimezone(UTC).isoformat()


def _decode_timestamp(payload: dict[str, Any], field: str, what: str) -> datetime:
    raw = _require_str(payload, field, what)
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise PersistenceError(f"stored {what} has unparsable {field}: {raw!r}") from exc
    if moment.tzinfo is None:
        raise PersistenceError(f"stored {what} has a naive {field}: {raw!r}")
    return moment.astimezone(UTC)


def _require_str(payload: dict[str, Any], field: str, what: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str):
        raise PersistenceError(f"stored {what} field {field!r} must be a string, got {value!r}")
    return value


def _require_int(payload: dict[str, Any], field: str, what: str) -> int:
    value = payload.get(field)
    # bool is a subclass of int; a stored `true` is corruption, not a count.
    if not isinstance(value, int) or isinstance(value, bool):
        raise PersistenceError(f"stored {what} field {field!r} must be an integer, got {value!r}")
    return value


def _require_float(payload: dict[str, Any], field: str, what: str) -> float:
    value = payload.get(field)
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise PersistenceError(f"stored {what} field {field!r} must be a number, got {value!r}")
    return float(value)
