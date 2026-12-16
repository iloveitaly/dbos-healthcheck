"Tests for the background HTTP healthcheck server"

import http.client
import json
import logging
import socket
import struct
import threading
from pathlib import Path

import pytest
from dbos import DBOS

from dbos_healthcheck import (
    HealthcheckServer,
    HealthStatus,
    start_healthcheck_server,
)

LOCALHOST = "127.0.0.1"
REQUEST_TIMEOUT_SEC = 5.0


def _request(
    port: int,
    method: str = "GET",
    path: str = "/healthcheck",
) -> tuple[int, dict[str, str], bytes]:
    "Send an HTTP request to the local healthcheck server and return status, headers, and body"

    conn = http.client.HTTPConnection(LOCALHOST, port, timeout=REQUEST_TIMEOUT_SEC)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        body = response.read()
        headers = {k.lower(): v for k, v in response.getheaders()}
        return response.status, headers, body
    finally:
        conn.close()


def test_server_healthy_get_and_head() -> None:
    with HealthcheckServer(
        host=LOCALHOST,
        port=0,
        health_check=lambda: HealthStatus(True, "ok"),
    ) as server:
        assert server.is_running is True
        assert server.host == LOCALHOST
        assert server.port > 0
        assert server.path == "/healthcheck"

        status, headers, body = _request(server.port, "GET", "/healthcheck?probe=1")
        assert status == 200
        assert headers["content-type"] == "application/json"
        assert headers["cache-control"] == "no-store"
        assert json.loads(body) == {"status": "ok"}

        head_status, head_headers, head_body = _request(
            server.port, "HEAD", "/healthcheck"
        )
        assert head_status == 200
        assert head_body == b""
        assert int(head_headers["content-length"]) == len(body)

    assert server.is_running is False


def test_server_unhealthy_returns_503() -> None:
    with HealthcheckServer(
        host=LOCALHOST,
        port=0,
        health_check=lambda: HealthStatus(False, "dead dbos threads: ['queue']"),
    ) as server:
        status, _, body = _request(server.port, "GET", "/healthcheck")
        assert status == 503
        assert json.loads(body) == {
            "status": "unhealthy",
            "reason": "dead dbos threads: ['queue']",
        }

        head_status, _, head_body = _request(server.port, "HEAD", "/healthcheck")
        assert head_status == 503
        assert head_body == b""


def test_server_unknown_path_returns_404_and_normalizes_custom_path() -> None:
    with HealthcheckServer(
        host=LOCALHOST,
        port=0,
        path="healthz",
        health_check=lambda: HealthStatus(True, "ok"),
    ) as server:
        assert server.path == "/healthz"

        ok_status, _, _ = _request(server.port, "GET", "/healthz")
        assert ok_status == 200

        not_found_status, _, body = _request(server.port, "GET", "/healthcheck")
        assert not_found_status == 404
        assert json.loads(body) == {"status": "not_found"}


def test_start_healthcheck_server_idempotent_start_and_stop() -> None:
    server = start_healthcheck_server(
        host=LOCALHOST,
        port=0,
        health_check=lambda: HealthStatus(True, "ok"),
    )
    bound_port = server.port

    # calling start() again or entering context manager reuses the existing server
    assert server.start() is server
    assert server.port == bound_port

    with server:
        status, _, _ = _request(server.port)
        assert status == 200

    assert server.is_running is False
    # calling stop() again is a safe no-op
    server.stop()


def test_server_full_dbos_lifecycle(tmp_path: Path) -> None:
    stop_event = threading.Event()
    db_path = tmp_path / "lifecycle.sqlite"

    with start_healthcheck_server(
        stop_event=stop_event,
        host=LOCALHOST,
        port=0,
    ) as server:
        # before DBOS is initialized
        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body)["reason"] == "dbos not initialized"

        # after DBOS launches
        DBOS(
            config={
                "name": "dbos-healthcheck-lifecycle",
                "system_database_url": f"sqlite:///{db_path}",
            }
        )
        DBOS.launch()

        status, _, body = _request(server.port)
        assert status == 200
        assert json.loads(body) == {"status": "ok"}

        # graceful shutdown signal flips healthcheck to 503 immediately
        stop_event.set()
        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body) == {
            "status": "unhealthy",
            "reason": "shutting down",
        }

        # clearing stop_event and destroying DBOS reports uninitialized
        stop_event.clear()
        DBOS.destroy(destroy_registry=True)
        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body)["reason"] == "dbos not initialized"


def test_server_ready_event_gates_200_until_queues_registered(
    tmp_path: Path,
) -> None:
    stop_event = threading.Event()
    ready_event = threading.Event()
    db_path = tmp_path / "ready_gate.sqlite"

    with start_healthcheck_server(
        stop_event=stop_event,
        ready_event=ready_event,
        host=LOCALHOST,
        port=0,
    ) as server:
        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body)["reason"] == "dbos not initialized"

        DBOS(
            config={
                "name": "dbos-healthcheck-ready-gate",
                "system_database_url": f"sqlite:///{db_path}",
            }
        )
        DBOS.launch()

        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body)["reason"] == "worker starting"

        DBOS.register_queue("jobs")
        ready_event.set()

        status, _, body = _request(server.port)
        assert status == 200
        assert json.loads(body) == {"status": "ok"}

        stop_event.set()
        status, _, body = _request(server.port)
        assert status == 503
        assert json.loads(body)["reason"] == "shutting down"


def test_server_suppresses_client_disconnect_without_stderr_traceback(
    capsys: pytest.CaptureFixture[str],
) -> None:
    entered_handler = threading.Event()
    release_handler = threading.Event()

    def slow_or_fast_check() -> HealthStatus:
        if not release_handler.is_set():
            entered_handler.set()
            release_handler.wait(timeout=2.0)

        return HealthStatus(True, "ok")

    with HealthcheckServer(
        host=LOCALHOST,
        port=0,
        health_check=slow_or_fast_check,
    ) as server:
        sock = socket.create_connection((LOCALHOST, server.port), timeout=2.0)
        try:
            sock.sendall(
                b"GET /healthcheck HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
            )
            assert entered_handler.wait(timeout=2.0)
            # force TCP RST on close so wfile.write raises BrokenPipeError or ConnectionResetError
            sock.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_LINGER,
                struct.pack("ii", 1, 0),
            )
        finally:
            sock.close()

        release_handler.set()

        # server remains healthy for subsequent clients and does not dump a traceback to stderr
        status, _, body = _request(server.port)
        assert status == 200
        assert json.loads(body) == {"status": "ok"}

    captured = capsys.readouterr()
    assert "Traceback" not in captured.err


def test_server_logs_lifecycle_503_at_debug_and_fault_503_at_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    current_status = HealthStatus(False, "worker starting")

    with (
        caplog.at_level(logging.DEBUG, logger="dbos_healthcheck.server"),
        HealthcheckServer(
            host=LOCALHOST,
            port=0,
            health_check=lambda: current_status,
        ) as server,
    ):
        status_starting, _, _ = _request(server.port)
        assert status_starting == 503

        current_status = HealthStatus(False, "shutting down")
        status_shutting_down, _, _ = _request(server.port)
        assert status_shutting_down == 503

        current_status = HealthStatus(False, "database check failed: boom")
        status_fault, _, _ = _request(server.port)
        assert status_fault == 503

    warning_messages = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    debug_messages = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ]

    assert warning_messages == ["dbos worker unhealthy: database check failed: boom"]
    assert "dbos worker not ready: worker starting" in debug_messages
    assert "dbos worker not ready: shutting down" in debug_messages
