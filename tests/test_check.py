import threading
import time
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import sqlalchemy as sa
from dbos import DBOS
from dbos._dbos import _get_dbos_instance
from dbos._sys_db_postgres import PostgresSystemDatabase

import dbos_healthcheck.check as check_module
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


def test_unhealthy_when_ready_event_unset(launched_dbos: DBOS) -> None:
    ready_event = threading.Event()

    status = check_worker_health(ready_event=ready_event)

    assert status == HealthStatus(False, "worker starting")
    assert is_worker_healthy(ready_event=ready_event) is False

    ready_event.set()

    assert check_worker_health(ready_event=ready_event) == HealthStatus(True, "ok")
    assert is_worker_healthy(ready_event=ready_event) is True


def test_stop_event_takes_precedence_over_unset_ready_event(
    launched_dbos: DBOS,
) -> None:
    stop_event = threading.Event()
    ready_event = threading.Event()
    stop_event.set()

    status = check_worker_health(stop_event, ready_event=ready_event)

    assert status == HealthStatus(False, "shutting down")
    assert is_worker_healthy(stop_event, ready_event=ready_event) is False


def test_unhealthy_when_partial_background_threads_started(
    launched_dbos: DBOS,
) -> None:
    original_threads = list(launched_dbos._background_threads)
    launched_dbos._background_threads = [
        thread
        for thread in original_threads
        if not thread.name.endswith("(dynamic_scheduler_loop)")
    ]

    try:
        status = check_worker_health()
    finally:
        launched_dbos._background_threads = original_threads

    assert status == HealthStatus(False, "dbos background threads not started")

    original_loop_thread = launched_dbos._background_event_loop._thread
    launched_dbos._background_event_loop._thread = None
    try:
        loop_status = check_worker_health()
    finally:
        launched_dbos._background_event_loop._thread = original_loop_thread

    assert loop_status == HealthStatus(False, "dbos background threads not started")


def test_unhealthy_on_missing_private_attribute(
    launched_dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with monkeypatch.context() as mp:
        mp.delattr(launched_dbos, "_background_threads")
        status = check_worker_health()

    assert status.healthy is False
    assert status.reason.startswith("dbos internal check failed:")


def test_concurrent_probes_serialize_database_access(
    launched_dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_connect = launched_dbos._sys_db.engine.connect
    state_lock = threading.Lock()
    active_calls = 0
    max_active_calls = 0

    def tracked_connect() -> sa.Connection:
        nonlocal active_calls, max_active_calls
        if not threading.current_thread().name.startswith("health-probe"):
            return original_connect()

        with state_lock:
            active_calls += 1
            max_active_calls = max(max_active_calls, active_calls)

        try:
            time.sleep(0.03)
            return original_connect()
        finally:
            with state_lock:
                active_calls -= 1

    monkeypatch.setattr(launched_dbos._sys_db.engine, "connect", tracked_connect)

    with ThreadPoolExecutor(
        max_workers=4, thread_name_prefix="health-probe"
    ) as executor:
        results = list(executor.map(lambda _: check_worker_health(), range(4)))

    assert results == [HealthStatus(True, "ok")] * 4
    assert max_active_calls == 1


def test_concurrent_probe_fails_fast_when_in_flight_probe_stalls(
    launched_dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(check_module, "DB_CHECK_LOCK_TIMEOUT_SEC", 0.05)

    original_connect = launched_dbos._sys_db.engine.connect
    entered_connect = threading.Event()
    release_connect = threading.Event()

    def maybe_stalled_connect() -> sa.Connection:
        if threading.current_thread().name == "stalled-probe":
            entered_connect.set()
            release_connect.wait(timeout=5.0)
        return original_connect()

    monkeypatch.setattr(launched_dbos._sys_db.engine, "connect", maybe_stalled_connect)

    stalled_result: list[HealthStatus] = []

    def run_stalled_probe() -> None:
        stalled_result.append(check_worker_health())

    stalled_thread = threading.Thread(target=run_stalled_probe, name="stalled-probe")
    stalled_thread.start()
    try:
        assert entered_connect.wait(timeout=2.0)

        started_at = time.monotonic()
        contending_status = check_worker_health()
        elapsed = time.monotonic() - started_at

        assert contending_status == HealthStatus(
            False,
            "database check failed: timed out waiting for in-flight probe",
        )
        assert elapsed < 0.5
    finally:
        release_connect.set()
        stalled_thread.join(timeout=2.0)

    assert stalled_result == [HealthStatus(True, "ok")]
    assert check_worker_health() == HealthStatus(True, "ok")
