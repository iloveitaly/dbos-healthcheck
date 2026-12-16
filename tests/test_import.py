"Smoke tests for package import and version metadata"

import dbos_healthcheck


def test_import() -> None:
    assert isinstance(dbos_healthcheck.__name__, str)


def test_version() -> None:
    assert isinstance(dbos_healthcheck.__version__, str)
