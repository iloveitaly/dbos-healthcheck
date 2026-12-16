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

from dbos_healthcheck import HealthStatus, check_worker_health, start_healthcheck_server

from tests.worker_app import ECHO_WORKFLOW_NAME, QUEUE_NAME, SLOW_WORKFLOW_NAME

DEFAULT_DATABASE_URL = "postgresql://root:password@localhost:5432/development"
WORKER_SCRIPT_PATH = Path(__file__).resolve().parent / "worker_app.py"
HTTP_POLL_INTERVAL_SEC = 0.05
STARTUP_TIMEOUT_SEC = 20.0
SHUTDOWN_TIMEOUT_SEC = 15.0


def _to_sqlalchemy_url(database_url: str) -> str:
    parsed = make_url(database_url)
    if parsed.drivername == "postgresql":
        parsed = parsed.set(drivername="postgresql+psycopg")

    return parsed.render_as_string(hide_password=False)


def _can_connect_postgres(database_url: str) -> bool:
    engine = sa.create_engine(
        _to_sqlalchemy_url(database_url),
        connect_args={"connect_timeout": 2},
    )
    try:
        with engine.connect() as conn:
            conn.execute(sa.text("SELECT 1"))
        return True
    except SQLAlchemyError:
        return False
    finally:
        engine.dispose()


def _docker_compose_postgres_url(base_url: str) -> str | None:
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
    return parsed.set(host="127.0.0.1", port=int(port_str)).render_as_string(
        hide_password=False
    )


def _resolve_postgres_url() -> str:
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
            conn.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
    finally:
        engine.dispose()


def _http_get(port: int, path: str = "/healthcheck") -> tuple[int, dict[str, str]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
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
    port_file: Path,
    proc: subprocess.Popen[str],
    timeout_sec: float = STARTUP_TIMEOUT_SEC,
) -> int:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            stdout, stderr = proc.communicate()
            pytest.fail(
                f"Worker exited prematurely with code {proc.returncode}\n"
                f"stdout:\n{stdout}\nstderr:\n{stderr}"
            )

        if port_file.exists():
            content = port_file.read_text().strip()
            if content.isdigit():
                return int(content)

        time.sleep(HTTP_POLL_INTERVAL_SEC)

    pytest.fail(f"Timed out waiting for worker port file {port_file}")


def _wait_for_status(
    port: int,
    expected_status: int,
    proc: subprocess.Popen[str] | None = None,
    timeout_sec: float = STARTUP_TIMEOUT_SEC,
) -> dict[str, str]:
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
            if status == expected_status:
                return body
        except OSError:
            pass

        time.sleep(HTTP_POLL_INTERVAL_SEC)

    pytest.fail(
        f"Timed out waiting for HTTP {expected_status} on port {port}; last response: {last_result}"
    )


def _wait_for_file(path: Path, timeout_sec: float = STARTUP_TIMEOUT_SEC) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if path.exists():
            return

        time.sleep(HTTP_POLL_INTERVAL_SEC)

    pytest.fail(f"Timed out waiting for file {path}")


def _spawn_worker(
    *,
    database_url: str,
    schema: str,
    app_name: str,
    port_file: Path,
    gate_file: Path | None = None,
    ready_gate_file: Path | None = None,
) -> subprocess.Popen[str]:
    env = dict(os.environ)
    env["WORKER_DATABASE_URL"] = database_url
    env["WORKER_DBOS_SCHEMA"] = schema
    env["WORKER_APP_NAME"] = app_name
    env["WORKER_PORT_FILE"] = str(port_file)
    if gate_file is not None:
        env["WORKER_STARTUP_GATE_FILE"] = str(gate_file)
    else:
        env.pop("WORKER_STARTUP_GATE_FILE", None)

    if ready_gate_file is not None:
        env["WORKER_READY_GATE_FILE"] = str(ready_gate_file)
    else:
        env.pop("WORKER_READY_GATE_FILE", None)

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


@pytest.fixture(autouse=True)
def clean_dbos_after_test() -> Generator[None]:
    yield
    DBOS.destroy(destroy_registry=True)


def test_e2e_standalone_worker_subprocess_postgres(
    postgres_schema: tuple[str, str],
    tmp_path: Path,
) -> None:
    database_url, schema = postgres_schema
    app_name = f"e2e-worker-{uuid.uuid4().hex[:8]}"
    port_file = tmp_path / "worker.port"
    started_file = tmp_path / "slow.started"

    proc = _spawn_worker(
        database_url=database_url,
        schema=schema,
        app_name=app_name,
        port_file=port_file,
    )

    try:
        port = _wait_for_port(port_file, proc)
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
                str(started_file),
                1.5,
            )
            _wait_for_file(started_file)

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
    port_file = tmp_path / "worker.port"
    gate_file = tmp_path / "launch.gate"
    ready_gate_file = tmp_path / "ready.gate"

    proc = _spawn_worker(
        database_url=f"sqlite:///{db_path}",
        schema="dbos",
        app_name="e2e-startup-gate",
        port_file=port_file,
        gate_file=gate_file,
        ready_gate_file=ready_gate_file,
    )

    try:
        port = _wait_for_port(port_file, proc)

        # before DBOS.launch(), server responds 503 instead of connection refused
        startup_body = _wait_for_status(port, 503, proc=proc)
        assert startup_body == {
            "status": "unhealthy",
            "reason": "dbos not initialized",
        }

        # release launch gate while ready_event stays unset after DBOS.launch()
        gate_file.write_text("go")
        deadline = time.monotonic() + STARTUP_TIMEOUT_SEC
        starting_body: dict[str, str] | None = None
        while time.monotonic() < deadline:
            status, body = _http_get(port)
            if status == 503 and body["reason"] == "worker starting":
                starting_body = body
                break
            time.sleep(HTTP_POLL_INTERVAL_SEC)

        assert starting_body == {
            "status": "unhealthy",
            "reason": "worker starting",
        }

        # release ready gate after queue registration and verify transition to 200
        ready_gate_file.write_text("ready")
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
        t for t in instance._background_threads if t.name.endswith("(run_notifier)")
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
        t for t in instance._background_threads if t.name.endswith("(run_notifier)")
    ]
    assert len(notifier_threads) == 1
    notifier_threads[0].join(timeout=2.0)
    assert notifier_threads[0].is_alive() is False

    with start_healthcheck_server(host="127.0.0.1", port=0) as server:
        status, body = _http_get(server.port)
        assert status == 200
        assert body == {"status": "ok"}

        # simulate broken system DB schema while worker is running
        with instance._sys_db.engine.begin() as conn:
            conn.execute(sa.text(f'DROP TABLE "{schema}".queues'))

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

    with start_healthcheck_server(host="127.0.0.1", port=0) as server:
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
        sock.bind(("127.0.0.1", 0))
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
        .set(host="127.0.0.1", port=closed_port)
        .render_as_string(hide_password=False)
    )
    unreachable_engine = sa.create_engine(
        unreachable_url,
        connect_args={"connect_timeout": 1},
    )

    with start_healthcheck_server(host="127.0.0.1", port=0) as server:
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
