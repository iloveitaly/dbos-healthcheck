import threading
from typing import NamedTuple

from dbos import DBOS
from dbos._dbos import _get_dbos_instance
from dbos._error import DBOSException
from dbos._sys_db_postgres import PostgresSystemDatabase
from sqlalchemy.exc import SQLAlchemyError

NOTIFIER_THREAD_SUFFIX = "(run_notifier)"


class HealthStatus(NamedTuple):
    healthy: bool
    reason: str


def _is_notifier_expected_alive(instance: DBOS) -> bool:
    sys_db = instance._sys_db_field
    return isinstance(sys_db, PostgresSystemDatabase) and sys_db.use_listen_notify


def _dead_background_threads(instance: DBOS) -> list[str]:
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


def check_worker_health(stop_event: threading.Event | None = None) -> HealthStatus:
    """
    Evaluate whether the standalone DBOS worker in this process is ready and healthy.

    Checks graceful-shutdown state, DBOS launch state and background thread liveness,
    and system database reachability via `DBOS.list_queues()`.
    """

    if stop_event is not None and stop_event.is_set():
        return HealthStatus(False, "shutting down")

    try:
        # DBOS does not expose a public accessor for the active instance or its background threads
        instance = _get_dbos_instance()
    except DBOSException:
        return HealthStatus(False, "dbos not initialized")

    # _destroy() clears _initialized immediately while waiting for in-flight workflows to drain
    if not instance._initialized:
        return HealthStatus(False, "dbos shutting down")

    if not instance._launched:
        return HealthStatus(False, "dbos not launched")

    # _launch() flips _launched before running migrations or spawning threads
    if not instance._background_threads:
        return HealthStatus(False, "dbos background threads not started")

    dead = _dead_background_threads(instance)
    if dead:
        return HealthStatus(False, f"dead dbos threads: {dead}")

    try:
        DBOS.list_queues()
    except (DBOSException, SQLAlchemyError, OSError) as exc:
        return HealthStatus(False, f"database check failed: {exc}")

    return HealthStatus(True, "ok")


def is_worker_healthy(stop_event: threading.Event | None = None) -> bool:
    "Return True if the standalone DBOS worker passes all health checks"

    return check_worker_health(stop_event).healthy
