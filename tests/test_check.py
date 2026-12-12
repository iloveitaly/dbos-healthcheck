import threading
from collections.abc import Generator
from pathlib import Path

import pytest
import sqlalchemy as sa
from dbos import DBOS
from dbos._dbos import _get_dbos_instance
from dbos._sys_db_postgres import PostgresSystemDatabase

from dbos_healthcheck import HealthStatus, check_worker_health, is_worker_healthy


@pytest.fixture
def launched_dbos(tmp_path: Path) -> Generator[DBOS]:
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


def test_unhealthy_when_stop_event_is_set() -> None:
    stop_event = threading.Event()
    stop_event.set()

    status = check_worker_health(stop_event)

    assert status == HealthStatus(False, "shutting down")
    assert is_worker_healthy(stop_event) is False


def test_unhealthy_when_dbos_not_initialized() -> None:
    DBOS.destroy(destroy_registry=True)

    healthy, reason = check_worker_health()

    assert healthy is False
    assert reason == "dbos not initialized"


def test_unhealthy_when_dbos_not_launched(tmp_path: Path) -> None:
    db_path = tmp_path / "unlaunched.sqlite"
    DBOS(
        config={
            "name": "dbos-healthcheck-unlaunched",
            "system_database_url": f"sqlite:///{db_path}",
        }
    )

    status = check_worker_health()

    assert status == HealthStatus(False, "dbos not launched")


def test_healthy_when_dbos_launched(launched_dbos: DBOS) -> None:
    stop_event = threading.Event()

    status = check_worker_health(stop_event)

    assert status == HealthStatus(True, "ok")
    assert is_worker_healthy(stop_event) is True
    assert launched_dbos._launched is True


def test_unhealthy_when_dbos_destroying(launched_dbos: DBOS) -> None:
    launched_dbos._initialized = False

    status = check_worker_health()

    assert status == HealthStatus(False, "dbos shutting down")


def test_unhealthy_when_background_threads_not_started(launched_dbos: DBOS) -> None:
    original_threads = list(launched_dbos._background_threads)
    launched_dbos._background_threads = []

    try:
        status = check_worker_health()
    finally:
        launched_dbos._background_threads = original_threads

    assert status == HealthStatus(False, "dbos background threads not started")


def test_unhealthy_when_background_thread_dies(launched_dbos: DBOS) -> None:
    dead_thread = threading.Thread(target=lambda: None, name="dead-queue-thread")
    dead_thread.start()
    dead_thread.join()

    launched_dbos._background_threads.append(dead_thread)
    try:
        status = check_worker_health()
    finally:
        launched_dbos._background_threads.remove(dead_thread)

    assert status.healthy is False
    assert "dead-queue-thread" in status.reason


def test_unhealthy_when_event_loop_thread_dies(launched_dbos: DBOS) -> None:
    dead_loop_thread = threading.Thread(target=lambda: None, name="dead-event-loop")
    dead_loop_thread.start()
    dead_loop_thread.join()

    original_thread = launched_dbos._background_event_loop._thread
    launched_dbos._background_event_loop._thread = dead_loop_thread
    try:
        status = check_worker_health()
    finally:
        launched_dbos._background_event_loop._thread = original_thread

    assert status.healthy is False
    assert "dead-event-loop" in status.reason


def test_unhealthy_when_postgres_notifier_thread_dies(
    launched_dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakePostgresSysDb(PostgresSystemDatabase):
        def __init__(self) -> None:
            self.use_listen_notify = True

    monkeypatch.setattr(launched_dbos, "_sys_db_field", _FakePostgresSysDb())

    status = check_worker_health()

    assert status.healthy is False
    assert "run_notifier" in status.reason


def test_unhealthy_when_system_database_query_fails(launched_dbos: DBOS) -> None:
    with launched_dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.text("DROP TABLE queues"))

    status = check_worker_health()

    assert status.healthy is False
    assert status.reason.startswith("database check failed:")
