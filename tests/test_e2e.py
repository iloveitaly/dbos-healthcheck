"End-to-end Postgres and subprocess tests for standalone DBOS workers"

import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Generator
from pathlib import Path

import pytest
import sqlalchemy as sa
from dbos import DBOS, DBOSClient
from dbos._dbos import _get_dbos_instance
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from dbos_healthcheck import (
    DEFAULT_PATH,
    HealthStatus,
    check_worker_health,
    start_healthcheck_server,
)
from dbos_healthcheck.check import NOTIFIER_THREAD_SUFFIX

from tests.worker_app import ECHO_WORKFLOW_NAME, QUEUE_NAME, SLOW_WORKFLOW_NAME

LOCALHOST = "127.0.0.1"
DEFAULT_DATABASE_URL = "postgresql://root:password@localhost:5432/development"
WORKER_SCRIPT_PATH = Path(__file__).resolve().parent / "worker_app.py"
HTTP_REQUEST_TIMEOUT_SEC = 5.0
HTTP_POLL_INTERVAL_SEC = 0.05
STARTUP_TIMEOUT_SEC = 20.0
SHUTDOWN_TIMEOUT_SEC = 15.0


def _to_sqlalchemy_url(database_url: str) -> str:
    parsed = make_url(database_url)
    if parsed.drivername == "postgresql":
        parsed = parsed.set(drivername="postgresql+psycopg")

    return parsed.render_as_string(hide_password=False)


def _can_connect_postgres(database_url: str) -> bool:
    "Return True if a Postgres database URL responds to a trivial SELECT 1"

    engine = sa.create_engine(
        _to_sqlalchemy_url(database_url),
        connect_args={"connect_timeout": 2},
    )
    try:
        with engine.connect() as conn:
            conn.execute(sa.select(sa.literal(1)))
        return True
    except SQLAlchemyError:
        return False
    finally:
        engine.dispose()


def _docker_compose_postgres_url(base_url: str) -> str | None:
    "Resolve the mapped localhost port for the Docker Compose postgres service"

    result = subprocess.run(
        ["docker", "compose", "port", "postgres", "5432"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None

    lines = result.stdout.strip().splitlines()
    if not lines:
        return None

    port_str = lines[0].rsplit(":", 1)[-1]
    if not port_str.isdigit():
        return None

    parsed = make_url(base_url)
    return parsed.set(host=LOCALHOST, port=int(port_str)).render_as_string(
        hide_password=False
    )


def _resolve_postgres_url() -> str:
    "Return a reachable Postgres URL from DATABASE_URL or Docker Compose"

    env_url = os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
    if _can_connect_postgres(env_url):
        return env_url

    # on Linux without OrbStack DNS, docker compose binds Postgres to an ephemeral localhost port
    docker_url = _docker_compose_postgres_url(env_url)
    if docker_url is not None and _can_connect_postgres(docker_url):
        return docker_url

    if bool(os.environ.get("CI")):
        pytest.fail(f"Postgres is not reachable at {env_url}")

    pytest.skip(
        "Postgres is not reachable; run `just docker_up` to run Postgres E2E tests"
    )


def _drop_schema(database_url: str, schema: str) -> None:
    engine = sa.create_engine(_to_sqlalchemy_url(database_url))
    try:
        with engine.begin() as conn:
            conn.execute(sa.schema.DropSchema(schema, cascade=True, if_exists=True))
    finally:
        engine.dispose()


def _http_get(port: int, path: str = DEFAULT_PATH) -> tuple[int, dict[str, str]]:
    "Perform an HTTP GET request against localhost and return status code and JSON fields"

    conn = http.client.HTTPConnection(LOCALHOST, port, timeout=HTTP_REQUEST_TIMEOUT_SEC)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        raw = json.loads(response.read())
        assert isinstance(raw, dict)
        body: dict[str, str] = {}
        for key, value in raw.items():
            assert isinstance(key, str)
            assert isinstance(value, str)
            body[key] = value
        return response.status, body
    finally:
        conn.close()


def _wait_for_port(
    port_path: Path,
    proc: subprocess.Popen[str],
    timeout_sec: float = STARTUP_TIMEOUT_SEC,
) -> int:
    "Poll until the spawned worker writes its bound HTTP port or exits"

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            stdout, stderr = proc.communicate()
            pytest.fail(
                f"Worker exited prematurely with code {proc.returncode}\n"
                f"stdout:\n{stdout}\nstderr:\n{stderr}"
            )

        if not port_path.exists():
            time.sleep(HTTP_POLL_INTERVAL_SEC)
            continue

        content = port_path.read_text().strip()
        if content.isdigit():
            return int(content)

        time.sleep(HTTP_POLL_INTERVAL_SEC)

    pytest.fail(f"Timed out waiting for worker port path {port_path}")


def _wait_for_status(
    port: int,
    expected_status: int,
    proc: subprocess.Popen[str] | None = None,
    expected_reason: str | None = None,
    timeout_sec: float = STARTUP_TIMEOUT_SEC,
) -> dict[str, str]:
    "Poll the HTTP healthcheck endpoint until the expected status and optional reason appear"

    deadline = time.monotonic() + timeout_sec
    last_result: tuple[int, dict[str, str]] | None = None

    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            stdout, stderr = proc.communicate()
            pytest.fail(
                f"Worker exited with code {proc.returncode} while waiting for HTTP {expected_status}\n"
                f"stdout:\n{stdout}\nstderr:\n{stderr}"
            )

        try:
            status, body = _http_get(port)
            last_result = (status, body)
            matches_reason = (
                expected_reason is None or body.get("reason") == expected_reason
            )
            if status == expected_status and matches_reason:
                return body
        except OSError:
            pass

        time.sleep(HTTP_POLL_INTERVAL_SEC)

    pytest.fail(
        f"Timed out waiting for HTTP {expected_status} on port {port}; last response: {last_result}"
    )


def _set_optional_path_env(env: dict[str, str], key: str, path: Path | None) -> None:
    if path is None:
        env.pop(key, None)
        return

    env[key] = str(path)


def _spawn_worker(
    *,
    database_url: str,
    schema: str,
    app_name: str,
    port_path: Path,
    gate_path: Path | None = None,
    ready_gate_path: Path | None = None,
) -> subprocess.Popen[str]:
    "Start the standalone worker subprocess configured with test environment variables"

    env = os.environ.copy()
    env["WORKER_DATABASE_URL"] = database_url
    env["WORKER_DBOS_SCHEMA"] = schema
    env["WORKER_APP_NAME"] = app_name
    env["WORKER_PORT_PATH"] = str(port_path)
    _set_optional_path_env(env, "WORKER_STARTUP_GATE_PATH", gate_path)
    _set_optional_path_env(env, "WORKER_READY_GATE_PATH", ready_gate_path)

    return subprocess.Popen(
        [sys.executable, str(WORKER_SCRIPT_PATH)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


@pytest.fixture
def postgres_schema() -> Generator[tuple[str, str]]:
    database_url = _resolve_postgres_url()
    schema = f"dbos_hc_e2e_{uuid.uuid4().hex[:12]}"

    try:
        yield database_url, schema
    finally:
        DBOS.destroy(destroy_registry=True)
        _drop_schema(database_url, schema)


def test_e2e_standalone_worker_subprocess_postgres(
    postgres_schema: tuple[str, str],
    tmp_path: Path,
) -> None:
    database_url, schema = postgres_schema
    app_name = f"e2e-worker-{uuid.uuid4().hex[:8]}"
    port_path = tmp_path / "worker.port"
    started_path = tmp_path / "slow.started"

    proc = _spawn_worker(
        database_url=database_url,
        schema=schema,
        app_name=app_name,
        port_path=port_path,
    )

    try:
        port = _wait_for_port(port_path, proc)
        body = _wait_for_status(port, 200, proc=proc)
        assert body == {"status": "ok"}

        client = DBOSClient(
            system_database_url=database_url,
            dbos_system_schema=schema,
            application_name=app_name,
        )
        try:
            # verify the healthy standalone worker actually executes queued workflows
            echo_handle = client.enqueue(
                {
                    "workflow_name": ECHO_WORKFLOW_NAME,
                    "queue_name": QUEUE_NAME,
                },
                "hello-e2e",
            )
            assert echo_handle.get_result() == "echo:hello-e2e"

            # start an in-flight workflow, then send SIGTERM and verify 503 during drain
            slow_handle = client.enqueue(
                {
                    "workflow_name": SLOW_WORKFLOW_NAME,
                    "queue_name": QUEUE_NAME,
                },
                str(started_path),
                1.5,
            )
            while not started_path.exists():
                time.sleep(HTTP_POLL_INTERVAL_SEC)

            proc.send_signal(signal.SIGTERM)
            drain_body = _wait_for_status(port, 503, timeout_sec=5.0)
            assert drain_body == {
                "status": "unhealthy",
                "reason": "shutting down",
            }

            assert slow_handle.get_result() == "done"
            exit_code = proc.wait(timeout=SHUTDOWN_TIMEOUT_SEC)
            assert exit_code == 0
        finally:
            client.destroy()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_e2e_standalone_worker_startup_503_before_ready(tmp_path: Path) -> None:
    db_path = tmp_path / "startup_gate.sqlite"
    port_path = tmp_path / "worker.port"
    gate_path = tmp_path / "launch.gate"
    ready_gate_path = tmp_path / "ready.gate"

    proc = _spawn_worker(
        database_url=f"sqlite:///{db_path}",
        schema="dbos",
        app_name="e2e-startup-gate",
        port_path=port_path,
        gate_path=gate_path,
        ready_gate_path=ready_gate_path,
    )

    try:
        port = _wait_for_port(port_path, proc)

        # before DBOS.launch(), server responds 503 instead of connection refused
        startup_body = _wait_for_status(port, 503, proc=proc)
        assert startup_body == {
            "status": "unhealthy",
            "reason": "dbos not initialized",
        }

        # release launch gate while ready_event stays unset after DBOS.launch()
        gate_path.write_text("go")
        starting_body = _wait_for_status(
            port,
            503,
            proc=proc,
            expected_reason="worker starting",
        )
        assert starting_body == {
            "status": "unhealthy",
            "reason": "worker starting",
        }

        # release ready gate after queue registration and verify transition to 200
        ready_gate_path.write_text("ready")
        ready_body = _wait_for_status(port, 200, proc=proc)
        assert ready_body == {"status": "ok"}

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=SHUTDOWN_TIMEOUT_SEC) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_e2e_postgres_listen_notify_and_polling_modes(
    postgres_schema: tuple[str, str],
) -> None:
    database_url, schema = postgres_schema

    # Postgres with LISTEN/NOTIFY enabled: run_notifier thread must stay alive
    DBOS(
        config={
            "name": "e2e-pg-listen-notify",
            "system_database_url": database_url,
            "dbos_system_schema": schema,
            "use_listen_notify": True,
        }
    )
    DBOS.launch()

    instance = _get_dbos_instance()
    notifier_threads = [
        t
        for t in instance._background_threads
        if t.name.endswith(NOTIFIER_THREAD_SUFFIX)
    ]
    assert len(notifier_threads) == 1
    assert notifier_threads[0].is_alive() is True
    assert check_worker_health() == HealthStatus(True, "ok")

    DBOS.destroy(destroy_registry=True)

    # Postgres with LISTEN/NOTIFY disabled: run_notifier exits immediately, healthcheck stays healthy
    DBOS(
        config={
            "name": "e2e-pg-polling",
            "system_database_url": database_url,
            "dbos_system_schema": schema,
            "use_listen_notify": False,
        }
    )
    DBOS.launch()

    instance = _get_dbos_instance()
    notifier_threads = [
        t
        for t in instance._background_threads
        if t.name.endswith(NOTIFIER_THREAD_SUFFIX)
    ]
    assert len(notifier_threads) == 1
    notifier_threads[0].join(timeout=2.0)
    assert notifier_threads[0].is_alive() is False

    with start_healthcheck_server(host=LOCALHOST, port=0) as server:
        status, body = _http_get(server.port)
        assert status == 200
        assert body == {"status": "ok"}

        # simulate broken system DB schema while worker is running
        with instance._sys_db.engine.begin() as conn:
            instance._sys_db.tables.queues.drop(conn)

        status, body = _http_get(server.port)
        assert status == 503
        assert body["status"] == "unhealthy"
        assert body["reason"].startswith("database check failed:")


def test_e2e_detects_real_dbos_queue_thread_exit(
    postgres_schema: tuple[str, str],
) -> None:
    database_url, schema = postgres_schema

    DBOS(
        config={
            "name": "e2e-dead-queue-thread",
            "system_database_url": database_url,
            "dbos_system_schema": schema,
        }
    )
    DBOS.launch()
    instance = _get_dbos_instance()

    with start_healthcheck_server(host=LOCALHOST, port=0) as server:
        status, body = _http_get(server.port)
        assert status == 200
        assert body == {"status": "ok"}

        # stop the real DBOS queue_thread while keeping the rest of DBOS running
        for event in instance.background_thread_stop_events:
            event.set()

        queue_threads = [
            t for t in instance._background_threads if "queue_thread" in t.name
        ]
        assert len(queue_threads) == 1
        queue_threads[0].join(timeout=5.0)
        assert queue_threads[0].is_alive() is False

        status, body = _http_get(server.port)
        assert status == 503
        assert body["status"] == "unhealthy"
        assert "queue_thread" in body["reason"]


def _reserve_closed_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((LOCALHOST, 0))
        address = sock.getsockname()
        return int(address[1])


def test_e2e_postgres_tcp_outage_returns_503_without_hanging(
    postgres_schema: tuple[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database_url, schema = postgres_schema

    DBOS(
        config={
            "name": "e2e-pg-tcp-outage",
            "system_database_url": database_url,
            "dbos_system_schema": schema,
        }
    )
    DBOS.launch()
    instance = _get_dbos_instance()
    closed_port = _reserve_closed_port()
    unreachable_url = (
        make_url(_to_sqlalchemy_url(database_url))
        .set(host=LOCALHOST, port=closed_port)
        .render_as_string(hide_password=False)
    )
    unreachable_engine = sa.create_engine(
        unreachable_url,
        connect_args={"connect_timeout": 1},
    )

    with start_healthcheck_server(host=LOCALHOST, port=0) as server:
        status, body = _http_get(server.port)
        assert status == 200
        assert body == {"status": "ok"}

        try:
            with monkeypatch.context() as mp:
                mp.setattr(instance._sys_db, "engine", unreachable_engine)
                started = time.monotonic()
                status, body = _http_get(server.port)
                elapsed_sec = time.monotonic() - started
        finally:
            unreachable_engine.dispose()

        assert status == 503
        assert body["status"] == "unhealthy"
        assert body["reason"].startswith("database check failed:")
        assert elapsed_sec < 3.0

        status, body = _http_get(server.port)
        assert status == 200
        assert body == {"status": "ok"}
