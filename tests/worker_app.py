"""
Standalone DBOS worker script spawned as a subprocess by E2E tests.

Mirrors a production worker entrypoint: installs SIGTERM/SIGINT handlers, runs
`start_healthcheck_server`, launches DBOS, executes queued workflows, and drains
in-flight workflows on shutdown while continuing to serve 503 on `/healthcheck`.
"""

import os
import signal
import threading
import time
from pathlib import Path
from types import FrameType

from dbos import DBOS, DBOSConfig

from dbos_healthcheck import start_healthcheck_server

LOCALHOST = "127.0.0.1"
POLL_INTERVAL_SEC = 0.05
QUEUE_NAME = "default"
ECHO_WORKFLOW_NAME = "e2e.echo"
SLOW_WORKFLOW_NAME = "e2e.slow"
SHUTDOWN_SIGNALS = (signal.SIGTERM, signal.SIGINT)
SHUTDOWN_TIMEOUT_SEC = 10


@DBOS.workflow(name=ECHO_WORKFLOW_NAME)
def echo_workflow(value: str) -> str:
    return f"echo:{value}"


@DBOS.workflow(name=SLOW_WORKFLOW_NAME)
def slow_workflow(started_path: str, duration_sec: float) -> str:
    Path(started_path).write_text("started")
    time.sleep(duration_sec)
    return "done"


def _should_abort_at_gate(gate_env_var: str, stop_event: threading.Event) -> bool:
    "Return True if waiting on the gate path is interrupted by a shutdown signal"

    gate_path_env = os.environ.get(gate_env_var)
    if gate_path_env is None:
        return False

    gate_path = Path(gate_path_env)
    while not gate_path.exists() and not stop_event.is_set():
        time.sleep(POLL_INTERVAL_SEC)

    return stop_event.is_set()


def run_worker() -> None:
    "Run the standalone DBOS worker until signaled to shut down"

    stop_event = threading.Event()
    ready_event = threading.Event()

    def request_shutdown(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    for sig in SHUTDOWN_SIGNALS:
        signal.signal(sig, request_shutdown)

    system_database_url = os.environ["WORKER_DATABASE_URL"]
    schema = os.environ.get("WORKER_DBOS_SCHEMA", "dbos")
    app_name = os.environ.get("WORKER_APP_NAME", "dbos-healthcheck-e2e")
    port_path = Path(os.environ["WORKER_PORT_PATH"])

    with start_healthcheck_server(
        stop_event=stop_event,
        ready_event=ready_event,
        host=LOCALHOST,
        port=0,
    ) as server:
        # publish the OS-assigned port immediately so the test harness can probe startup 503s
        port_path.write_text(str(server.port))

        if _should_abort_at_gate("WORKER_STARTUP_GATE_PATH", stop_event):
            return

        config: DBOSConfig = {
            "name": app_name,
            "system_database_url": system_database_url,
            "dbos_system_schema": schema,
            "notification_listener_polling_interval_sec": POLL_INTERVAL_SEC,
        }
        DBOS(config=config)
        DBOS.launch()
        try:
            if _should_abort_at_gate("WORKER_READY_GATE_PATH", stop_event):
                return

            DBOS.register_queue(QUEUE_NAME, polling_interval_sec=POLL_INTERVAL_SEC)
            ready_event.set()
            stop_event.wait()
        finally:
            DBOS.destroy(workflow_completion_timeout_sec=SHUTDOWN_TIMEOUT_SEC)


if __name__ == "__main__":
    run_worker()
