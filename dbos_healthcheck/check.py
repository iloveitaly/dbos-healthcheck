"Health evaluation for standalone DBOS background workers"

import hashlib
import inspect
import threading
from collections.abc import Callable
from typing import NamedTuple

import sqlalchemy as sa
from dbos import DBOS
from dbos._dbos import _get_dbos_instance
from dbos._error import DBOSException
from dbos._event_loop import BackgroundEventLoop
from dbos._sys_db_postgres import PostgresSystemDatabase
from sqlalchemy.exc import SQLAlchemyError

NOTIFIER_THREAD_SUFFIX = "(run_notifier)"
CORE_THREAD_MARKERS: tuple[str, ...] = (
    "(run_notification_listener)",
    NOTIFIER_THREAD_SUFFIX,
    "(queue_thread)",
    "dbos-background-jobs",
    "(dynamic_scheduler_loop)",
)
POSTGRES_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '3000ms'"
DB_CHECK_LOCK_TIMEOUT_SEC = 3.0

REASON_OK = "ok"
REASON_SHUTTING_DOWN = "shutting down"
REASON_DBOS_NOT_INITIALIZED = "dbos not initialized"
REASON_DBOS_SHUTTING_DOWN = "dbos shutting down"
REASON_DBOS_NOT_LAUNCHED = "dbos not launched"
REASON_THREADS_NOT_STARTED = "dbos background threads not started"
REASON_WORKER_STARTING = "worker starting"
PROBE_LOCK_TIMEOUT_MESSAGE = "timed out waiting for in-flight probe"

EXPECTED_LIFECYCLE_REASONS: frozenset[str] = frozenset(
    {
        REASON_SHUTTING_DOWN,
        REASON_DBOS_NOT_INITIALIZED,
        REASON_DBOS_SHUTTING_DOWN,
        REASON_DBOS_NOT_LAUNCHED,
        REASON_THREADS_NOT_STARTED,
        REASON_WORKER_STARTING,
    }
)

_db_check_lock = threading.Lock()


def hash_function_code(func: Callable[..., object]) -> str:
    "Return the SHA-256 hex digest of a function's raw source code"

    source = inspect.getsource(func)
    return hashlib.sha256(source.encode()).hexdigest()


def assert_dbos_internals_unchanged() -> None:
    "Verify upstream DBOS methods inspected by health checks match expected source hashes"

    # https://github.com/dbos-inc/dbos-transact-py/blob/3.8.0/dbos/_dbos.py#L1106
    assert (
        hash_function_code(DBOS._launch)
        == "33747f764ab0de69f258376cf75c7bf8e40f360d908fc68c022d366eda486e70"
    ), (
        f"DBOS._launch changed ({hash_function_code(DBOS._launch)}); "
        "re-verify _launched and CORE_THREAD_MARKERS"
    )

    # https://github.com/dbos-inc/dbos-transact-py/blob/3.8.0/dbos/_dbos.py#L1476
    # https://github.com/dbos-inc/dbos-transact-py/blob/3.9.0/dbos/_dbos.py#L1478
    assert hash_function_code(DBOS._destroy) in {
        "228f01cecf734f9e96f25f9cf004a330d54b4b196e11190460720bb1ed89b6eb",
        "91df1df92a3816f52bf01e9ef6b430cfbbfef6b9f1e1e5347a18b5b254899ad2",
    }, (
        f"DBOS._destroy changed ({hash_function_code(DBOS._destroy)}); "
        "re-verify _initialized and _background_threads cleanup"
    )

    # https://github.com/dbos-inc/dbos-transact-py/blob/3.8.0/dbos/_sys_db_postgres.py#L549
    assert (
        hash_function_code(PostgresSystemDatabase.run_notifier)
        == "ea81026a61f702abc7bab79dfddd210beacd233a44fb5d2ed4f0b83792aad50b"
    ), (
        f"PostgresSystemDatabase.run_notifier changed ({hash_function_code(PostgresSystemDatabase.run_notifier)}); "
        "re-verify use_listen_notify and NOTIFIER_THREAD_SUFFIX"
    )

    # https://github.com/dbos-inc/dbos-transact-py/blob/3.8.0/dbos/_event_loop.py#L32
    assert (
        hash_function_code(BackgroundEventLoop.start)
        == "ed4ae7b8111dbb7a078cceb4aeec8bf75bfdd9aea1e996290957feac533a9d73"
    ), (
        f"BackgroundEventLoop.start changed ({hash_function_code(BackgroundEventLoop.start)}); "
        "re-verify _background_event_loop._thread"
    )


assert_dbos_internals_unchanged()


class HealthStatus(NamedTuple):
    healthy: bool
    reason: str


def _is_notifier_expected_alive(instance: DBOS) -> bool:
    sys_db = instance._sys_db_field
    return isinstance(sys_db, PostgresSystemDatabase) and sys_db.use_listen_notify


def _dead_background_threads(instance: DBOS) -> list[str]:
    "Return names of DBOS background threads that have unexpectedly exited"

    expect_notifier = _is_notifier_expected_alive(instance)
    dead: list[str] = []

    for thread in instance._background_threads:
        if thread.is_alive():
            continue

        # DBOS always spawns a notifier thread, but run_notifier returns immediately on SQLite or when use_listen_notify is disabled
        if not expect_notifier and thread.name.endswith(NOTIFIER_THREAD_SUFFIX):
            continue

        dead.append(thread.name)

    event_loop_thread = instance._background_event_loop._thread
    if event_loop_thread is not None and not event_loop_thread.is_alive():
        dead.append(event_loop_thread.name)

    return dead


def _has_thread_for_marker(threads: list[threading.Thread], marker: str) -> bool:
    return any(
        thread.name == marker or thread.name.endswith(marker) for thread in threads
    )


def _has_all_core_threads(instance: DBOS) -> bool:
    if instance._background_event_loop._thread is None:
        return False

    threads = instance._background_threads
    return all(
        _has_thread_for_marker(threads, marker) for marker in CORE_THREAD_MARKERS
    )


def _probe_system_database(instance: DBOS) -> None:
    "Execute a bounded SELECT 1 against the DBOS queues table under the probe lock"

    sys_db = instance._sys_db
    engine = sys_db.engine
    queues_table = sys_db.tables.queues

    # bound lock wait so a stalled TCP connect does not pile up request handler threads
    if not _db_check_lock.acquire(timeout=DB_CHECK_LOCK_TIMEOUT_SEC):
        raise TimeoutError(PROBE_LOCK_TIMEOUT_MESSAGE)

    try:
        with engine.connect() as conn:
            if isinstance(instance._sys_db_field, PostgresSystemDatabase):
                conn.execute(sa.text(POSTGRES_STATEMENT_TIMEOUT_SQL))

            conn.execute(sa.select(sa.literal(1)).select_from(queues_table).limit(1))
            conn.rollback()
    finally:
        _db_check_lock.release()


def _check_dbos_runtime_state(instance: DBOS) -> HealthStatus | None:
    "Check DBOS initialization, launch state, and background thread liveness"

    # _destroy() clears _initialized immediately while waiting for in-flight workflows to drain
    if not instance._initialized:
        return HealthStatus(False, REASON_DBOS_SHUTTING_DOWN)

    if not instance._launched:
        return HealthStatus(False, REASON_DBOS_NOT_LAUNCHED)

    # _launch() flips _launched before running migrations or spawning threads
    if not _has_all_core_threads(instance):
        return HealthStatus(False, REASON_THREADS_NOT_STARTED)

    dead = _dead_background_threads(instance)
    if dead:
        return HealthStatus(False, f"dead dbos threads: {dead}")

    return None


def check_worker_health(
    stop_event: threading.Event | None = None,
    *,
    ready_event: threading.Event | None = None,
) -> HealthStatus:
    """
    Evaluate whether the standalone DBOS worker in this process is ready and healthy.

    Checks graceful-shutdown state, DBOS launch state and background thread liveness,
    optional post-launch readiness, and system database reachability.
    """

    if stop_event is not None and stop_event.is_set():
        return HealthStatus(False, REASON_SHUTTING_DOWN)

    try:
        # DBOS does not expose a public accessor for the active instance or its background threads
        instance = _get_dbos_instance()
    except DBOSException:
        return HealthStatus(False, REASON_DBOS_NOT_INITIALIZED)

    try:
        unhealthy_state = _check_dbos_runtime_state(instance)
        if unhealthy_state is not None:
            return unhealthy_state

        if ready_event is not None and not ready_event.is_set():
            return HealthStatus(False, REASON_WORKER_STARTING)

        _probe_system_database(instance)
    except AttributeError as exc:
        return HealthStatus(False, f"dbos internal check failed: {exc}")
    except (DBOSException, SQLAlchemyError, OSError) as exc:
        return HealthStatus(False, f"database check failed: {exc}")

    return HealthStatus(True, REASON_OK)


def is_worker_healthy(
    stop_event: threading.Event | None = None,
    *,
    ready_event: threading.Event | None = None,
) -> bool:
    "Return True if the standalone DBOS worker passes all health checks"

    return check_worker_health(stop_event, ready_event=ready_event).healthy
