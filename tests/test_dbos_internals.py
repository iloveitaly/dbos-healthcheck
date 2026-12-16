"Tests for upstream DBOS source hash verification"

import pytest

import dbos_healthcheck.check as check_module
from dbos_healthcheck.check import assert_dbos_internals_unchanged, hash_function_code

EXPECTED_CHANGED_HASH = "0" * 64


def test_hash_function_code_returns_sha256_hex_digest() -> None:
    def _sample_one() -> int:
        return 1

    def _sample_two() -> int:
        return 2

    digest_one = hash_function_code(_sample_one)
    digest_two = hash_function_code(_sample_two)

    assert len(digest_one) == 64
    assert int(digest_one, 16) >= 0
    assert digest_one != digest_two


def test_dbos_internal_methods_unchanged() -> None:
    assert_dbos_internals_unchanged()


def test_assert_dbos_internals_unchanged_fails_when_hash_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        check_module,
        "hash_function_code",
        lambda _fn: EXPECTED_CHANGED_HASH,
    )

    with pytest.raises(AssertionError, match=EXPECTED_CHANGED_HASH):
        assert_dbos_internals_unchanged()
