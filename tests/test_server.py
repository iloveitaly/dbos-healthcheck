import http.client
import json
import threading
from collections.abc import Generator
from pathlib import Path

import pytest
from dbos import DBOS

from dbos_healthcheck import (
    HealthcheckServer,
    HealthStatus,
    start_healthcheck_server,
)


def _request(
    port: int,
    method: str = "GET",
    path: str = "/healthcheck",
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        body = response.read()
        headers = {k.lower(): v for k, v in response.getheaders()}
        return response.status, headers, body
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def clean_dbos_after_test() -> Generator[None]:
    yield
    DBOS.destroy(destroy_registry=True)


def test_server_healthy_get_and_head() -> None:
    with HealthcheckServer(
        host="127.0.0.1",
        port=0,
        health_check=lambda: HealthStatus(True, "ok"),
    ) as server:
        assert server.is_running is True
        assert server.host == "127.0.0.1"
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
        host="127.0.0.1",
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
        host="127.0.0.1",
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
        host="127.0.0.1",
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
        host="127.0.0.1",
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
