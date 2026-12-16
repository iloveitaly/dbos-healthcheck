"Shared pytest fixtures for DBOS lifecycle isolation"

from collections.abc import Generator
from pathlib import Path

import pytest
from dbos import DBOS
from dbos._dbos import _get_dbos_instance


@pytest.fixture
def launched_dbos(tmp_path: Path) -> Generator[DBOS]:
    "Launch an isolated SQLite-backed DBOS instance for a test"

    db_path = tmp_path / "dbos_healthcheck_test.sqlite"
    DBOS.destroy(destroy_registry=True)
    DBOS(
        config={
            "name": "dbos-healthcheck-test",
            "system_database_url": f"sqlite:///{db_path}",
        }
    )
    DBOS.launch()

    try:
        yield _get_dbos_instance()
    finally:
        DBOS.destroy(destroy_registry=True)


@pytest.fixture(autouse=True)
def clean_dbos_after_test() -> Generator[None]:
    yield
    DBOS.destroy(destroy_registry=True)
