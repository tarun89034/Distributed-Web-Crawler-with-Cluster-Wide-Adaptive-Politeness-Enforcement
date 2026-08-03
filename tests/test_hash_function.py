"""Tests for the hash function abstraction and its SHA-256 implementation."""

from crawler.infrastructure.hashing import SHA256_SPACE_SIZE, HashFunction, Sha256HashFunction
from tests.hashing_support import ConstantHashFunction, ScriptedHashFunction


class TestSha256HashFunction:
    def test_is_deterministic_across_instances(self) -> None:
        assert Sha256HashFunction().hash("example.com") == Sha256HashFunction().hash("example.com")

    def test_matches_known_digest(self) -> None:
        # Pins the encoding contract (UTF-8, big-endian, unsigned): a change
        # here silently reshuffles ownership across the whole cluster.
        expected = int("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", 16)
        assert Sha256HashFunction().hash("abc") == expected

    def test_output_is_unsigned_and_within_space(self) -> None:
        for key in ("", "a", "example.com", "ünïcodé.example"):
            position = Sha256HashFunction().hash(key)
            assert 0 <= position < SHA256_SPACE_SIZE

    def test_distinct_keys_hash_differently(self) -> None:
        function = Sha256HashFunction()
        assert function.hash("example.com") != function.hash("example.org")

    def test_encodes_as_utf8(self) -> None:
        # Non-ASCII must hash without error and stay stable.
        function = Sha256HashFunction()
        assert function.hash("bücher.example") == function.hash("bücher.example")


class TestProtocolConformance:
    def test_default_implementation_satisfies_protocol(self) -> None:
        function: HashFunction = Sha256HashFunction()
        assert isinstance(function.hash("k"), int)

    def test_test_doubles_satisfy_protocol(self) -> None:
        # Structural typing is the point of the Protocol: these doubles never
        # import or inherit from HashFunction.
        constant: HashFunction = ConstantHashFunction(position=7)
        scripted: HashFunction = ScriptedHashFunction(positions={"a": 3}, default=11)
        assert constant.hash("anything") == 7
        assert scripted.hash("a") == 3
        assert scripted.hash("unlisted") == 11
