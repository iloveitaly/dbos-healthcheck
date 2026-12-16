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

QUEUE_NAME = "default"
ECHO_WORKFLOW_NAME = "e2e.echo"
SLOW_WORKFLOW_NAME = "e2e.slow"
SHUTDOWN_SIGNALS = (signal.SIGTERM, signal.SIGINT)
SHUTDOWN_TIMEOUT_SEC = 10


@DBOS.workflow(name=ECHO_WORKFLOW_NAME)
def echo_workflow(value: str) -> str:
    return f"echo:{value}"


@DBOS.workflow(name=SLOW_WORKFLOW_NAME)
def slow_workflow(started_file: str, duration_sec: float) -> str:
    Path(started_file).write_text("started")
    time.sleep(duration_sec)
    return "done"


def _wait_for_gate_file(gate_path: Path, stop_event: threading.Event) -> None:
    while not gate_path.exists() and not stop_event.is_set():
        time.sleep(0.05)


def run_worker() -> None:
    stop_event = threading.Event()
    ready_event = threading.Event()

    def request_shutdown(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    for sig in SHUTDOWN_SIGNALS:
        signal.signal(sig, request_shutdown)

    system_database_url = os.environ["WORKER_DATABASE_URL"]
    schema = os.environ.get("WORKER_DBOS_SCHEMA", "dbos")
    app_name = os.environ.get("WORKER_APP_NAME", "dbos-healthcheck-e2e")
    port_file = Path(os.environ["WORKER_PORT_FILE"])
    gate_file_env = os.environ.get("WORKER_STARTUP_GATE_FILE")
    ready_gate_file_env = os.environ.get("WORKER_READY_GATE_FILE")

    with start_healthcheck_server(
        stop_event=stop_event,
        ready_event=ready_event,
        host="127.0.0.1",
        port=0,
    ) as server:
        # publish the OS-assigned port immediately so the test harness can probe startup 503s
        port_file.write_text(str(server.port))

        if gate_file_env is not None:
            _wait_for_gate_file(Path(gate_file_env), stop_event)
            if stop_event.is_set():
                return

        config: DBOSConfig = {
            "name": app_name,
            "system_database_url": system_database_url,
            "dbos_system_schema": schema,
            "notification_listener_polling_interval_sec": 0.05,
        }
        DBOS(config=config)
        DBOS.launch()
        try:
            if ready_gate_file_env is not None:
                _wait_for_gate_file(Path(ready_gate_file_env), stop_event)
                if stop_event.is_set():
                    return

            DBOS.register_queue(QUEUE_NAME, polling_interval_sec=0.05)
            ready_event.set()
            stop_event.wait()
        finally:
            DBOS.destroy(workflow_completion_timeout_sec=SHUTDOWN_TIMEOUT_SEC)


if __name__ == "__main__":
    run_worker()
