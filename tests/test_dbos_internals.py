from collections.abc import Callable

import pytest
from dbos import DBOS
from dbos._event_loop import BackgroundEventLoop
from dbos._sys_db_postgres import PostgresSystemDatabase

from dbos_healthcheck.check import hash_function_code

EXPECTED_INTERNAL_HASHES: list[tuple[str, Callable[..., object], str]] = [
    (
        "DBOS._launch",
        DBOS._launch,
        "33747f764ab0de69f258376cf75c7bf8e40f360d908fc68c022d366eda486e70",
    ),
    (
        "DBOS._destroy",
        DBOS._destroy,
        "228f01cecf734f9e96f25f9cf004a330d54b4b196e11190460720bb1ed89b6eb",
    ),
    (
        "PostgresSystemDatabase.run_notifier",
        PostgresSystemDatabase.run_notifier,
        "ea81026a61f702abc7bab79dfddd210beacd233a44fb5d2ed4f0b83792aad50b",
    ),
    (
        "BackgroundEventLoop.start",
        BackgroundEventLoop.start,
        "ed4ae7b8111dbb7a078cceb4aeec8bf75bfdd9aea1e996290957feac533a9d73",
    ),
]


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


@pytest.mark.parametrize(
    ("qualname", "fn", "expected_hash"),
    EXPECTED_INTERNAL_HASHES,
    ids=[name for name, _, _ in EXPECTED_INTERNAL_HASHES],
)
def test_dbos_internal_methods_unchanged(
    qualname: str,
    fn: Callable[..., object],
    expected_hash: str,
) -> None:
    actual_hash = hash_function_code(fn)
    assert actual_hash == expected_hash, (
        f"DBOS internal method {qualname} changed (expected {expected_hash}, got {actual_hash}). "
        "Re-verify dbos_healthcheck/check.py invariants (CORE_THREAD_MARKERS, "
        "NOTIFIER_THREAD_SUFFIX, _initialized, _launched, _sys_db_field, "
        "_sys_db.engine, _sys_db.tables.queues, PostgresSystemDatabase.use_listen_notify, "
        "_background_threads, _background_event_loop._thread) before updating this hash."
    )
