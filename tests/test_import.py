"""Test dbos-healthcheck."""

import dbos_healthcheck


def test_import() -> None:
    """Test that the package can be imported."""
    assert isinstance(dbos_healthcheck.__name__, str)


def test_version() -> None:
    """Test that the version is available."""
    assert isinstance(dbos_healthcheck.__version__, str)
