"""Tests for JSON serialization of coordination state."""

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from crawler.core.exceptions import PersistenceError
from crawler.core.models import Heartbeat, RateState
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.persistence import (
    SCHEMA_VERSION,
    decode_heartbeat,
    decode_rate_state,
    encode_heartbeat,
    encode_rate_state,
)

NOW = datetime(2026, 8, 3, 12, 30, 45, 123456, tzinfo=UTC)


def a_heartbeat(**overrides: object) -> Heartbeat:
    fields: dict[str, object] = {
        "node_id": NodeID("node-00"),
        "sequence": 42,
        "sent_at": NOW,
    }
    fields.update(overrides)
    return Heartbeat(**fields)  # type: ignore[arg-type]


def a_rate_state(**overrides: object) -> RateState:
    fields: dict[str, object] = {
        "domain": DomainName("example.com"),
        "tokens": 3.5,
        "last_refill_at": NOW,
    }
    fields.update(overrides)
    return RateState(**fields)  # type: ignore[arg-type]


class TestHeartbeatRoundTrip:
    def test_roundtrip_preserves_every_field(self) -> None:
        original = a_heartbeat()
        assert decode_heartbeat(encode_heartbeat(original)) == original

    def test_roundtrip_preserves_microseconds(self) -> None:
        decoded = decode_heartbeat(encode_heartbeat(a_heartbeat()))
        assert decoded.sent_at == NOW
        assert decoded.sent_at.microsecond == 123456

    def test_non_utc_timezone_is_normalised_to_utc(self) -> None:
        moscow = timezone(timedelta(hours=3))
        original = a_heartbeat(sent_at=NOW.astimezone(moscow))
        decoded = decode_heartbeat(encode_heartbeat(original))
        assert decoded.sent_at == NOW
        assert decoded.sent_at.tzinfo is UTC

    def test_zero_sequence_roundtrips(self) -> None:
        assert decode_heartbeat(encode_heartbeat(a_heartbeat(sequence=0))).sequence == 0

    def test_encoding_is_stable_for_equal_input(self) -> None:
        # Byte-identical output keeps stored values diffable.
        assert encode_heartbeat(a_heartbeat()) == encode_heartbeat(a_heartbeat())

    def test_payload_carries_a_schema_version(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        assert payload["v"] == SCHEMA_VERSION

    def test_payload_is_plain_json(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        assert payload["node_id"] == "node-00"
        assert payload["sequence"] == 42


class TestRateStateRoundTrip:
    def test_roundtrip_preserves_every_field(self) -> None:
        original = a_rate_state()
        assert decode_rate_state(encode_rate_state(original)) == original

    def test_integer_tokens_decode_as_float(self) -> None:
        decoded = decode_rate_state(encode_rate_state(a_rate_state(tokens=4)))
        assert decoded.tokens == 4.0
        assert isinstance(decoded.tokens, float)

    def test_zero_tokens_roundtrip(self) -> None:
        assert decode_rate_state(encode_rate_state(a_rate_state(tokens=0.0))).tokens == 0.0

    def test_domain_normalisation_survives(self) -> None:
        original = a_rate_state(domain=DomainName("EXAMPLE.COM"))
        assert decode_rate_state(encode_rate_state(original)).domain == DomainName("example.com")


class TestEncodingRejections:
    def test_naive_heartbeat_timestamp_is_rejected(self) -> None:
        naive = a_heartbeat(sent_at=NOW.replace(tzinfo=None))
        with pytest.raises(PersistenceError, match="timezone-aware"):
            encode_heartbeat(naive)

    def test_naive_rate_timestamp_is_rejected(self) -> None:
        naive = a_rate_state(last_refill_at=NOW.replace(tzinfo=None))
        with pytest.raises(PersistenceError, match="timezone-aware"):
            encode_rate_state(naive)


class TestDecodingRejections:
    @pytest.mark.parametrize("raw", ["", "not json", "{", "[1,2]", '"text"', "null"])
    def test_malformed_payloads_are_rejected(self, raw: str) -> None:
        with pytest.raises(PersistenceError):
            decode_heartbeat(raw)

    def test_unknown_schema_version_is_rejected(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        payload["v"] = SCHEMA_VERSION + 1
        with pytest.raises(PersistenceError, match="schema version"):
            decode_heartbeat(json.dumps(payload))

    def test_missing_schema_version_is_rejected(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        del payload["v"]
        with pytest.raises(PersistenceError, match="schema version"):
            decode_heartbeat(json.dumps(payload))

    @pytest.mark.parametrize("field", ["node_id", "sequence", "sent_at"])
    def test_missing_fields_are_rejected(self, field: str) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        del payload[field]
        with pytest.raises(PersistenceError, match=field):
            decode_heartbeat(json.dumps(payload))

    def test_boolean_sequence_is_rejected(self) -> None:
        # bool subclasses int; a stored `true` is corruption, not a count.
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        payload["sequence"] = True
        with pytest.raises(PersistenceError, match="sequence"):
            decode_heartbeat(json.dumps(payload))

    def test_naive_stored_timestamp_is_rejected(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        payload["sent_at"] = "2026-08-03T12:30:45"
        with pytest.raises(PersistenceError, match="naive"):
            decode_heartbeat(json.dumps(payload))

    def test_unparsable_timestamp_is_rejected(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        payload["sent_at"] = "yesterday"
        with pytest.raises(PersistenceError, match="unparsable"):
            decode_heartbeat(json.dumps(payload))

    def test_domain_invalid_for_the_model_is_rejected(self) -> None:
        payload = json.loads(encode_rate_state(a_rate_state()))
        payload["domain"] = "not a domain"
        with pytest.raises(PersistenceError, match="invalid value"):
            decode_rate_state(json.dumps(payload))

    def test_node_id_invalid_for_the_model_is_rejected(self) -> None:
        payload = json.loads(encode_heartbeat(a_heartbeat()))
        payload["node_id"] = "-bad-id"
        with pytest.raises(PersistenceError, match="invalid value"):
            decode_heartbeat(json.dumps(payload))

    def test_non_numeric_tokens_are_rejected(self) -> None:
        payload = json.loads(encode_rate_state(a_rate_state()))
        payload["tokens"] = "many"
        with pytest.raises(PersistenceError, match="tokens"):
            decode_rate_state(json.dumps(payload))


class TestNoPickle:
    def test_stored_payloads_are_utf8_json_text(self) -> None:
        # Guards the "never pickle" rule: the payload must be inspectable
        # text that cannot execute anything on load.
        encoded = encode_heartbeat(a_heartbeat())
        assert isinstance(encoded, str)
        assert json.loads(encoded)
        assert encoded.encode("utf-8").decode("utf-8") == encoded
