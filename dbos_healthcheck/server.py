"Background HTTP server exposing the standalone DBOS worker healthcheck endpoint"

import json
import logging
import threading
from collections.abc import Callable
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType
from typing import Self, override
from urllib.parse import urlsplit

from .check import EXPECTED_LIFECYCLE_REASONS, HealthStatus, check_worker_health

DEFAULT_HOST: str = "0.0.0.0"
DEFAULT_PORT: int = 9000
DEFAULT_PATH: str = "/healthcheck"
SERVER_THREAD_NAME = "dbos-healthcheck-server"
SHUTDOWN_JOIN_TIMEOUT_SEC = 5.0

log = logging.getLogger(__name__)


def _normalize_path(path: str) -> str:
    if not path.startswith("/"):
        return f"/{path}"

    return path


def _log_unhealthy_reason(reason: str) -> None:
    if reason in EXPECTED_LIFECYCLE_REASONS:
        log.debug("dbos worker not ready: %s", reason)
        return

    log.warning("dbos worker unhealthy: %s", reason)


class _HealthcheckHTTPServer(ThreadingHTTPServer):
    "Threading HTTP server carrying the configured healthcheck path and probe callable"

    def __init__(
        self,
        server_address: tuple[str, int],
        healthcheck_path: str,
        health_check: Callable[[], HealthStatus],
    ) -> None:
        self.healthcheck_path = healthcheck_path
        self.health_check = health_check
        super().__init__(server_address, _HealthcheckRequestHandler)


class _HealthcheckRequestHandler(BaseHTTPRequestHandler):
    "HTTP handler serving JSON health status for GET and HEAD probes"

    def do_GET(self) -> None:
        self._handle_request(include_body=True)

    def do_HEAD(self) -> None:
        self._handle_request(include_body=False)

    def _handle_request(self, *, include_body: bool) -> None:
        "Dispatch incoming probe paths and write JSON health status responses"

        assert isinstance(self.server, _HealthcheckHTTPServer)

        request_path = urlsplit(self.path).path
        if request_path != self.server.healthcheck_path:
            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"status": "not_found"},
                include_body=include_body,
            )
            return

        status = self.server.health_check()
        if status.healthy:
            self._send_json(
                HTTPStatus.OK,
                {"status": "ok"},
                include_body=include_body,
            )
            return

        _log_unhealthy_reason(status.reason)
        self._send_json(
            HTTPStatus.SERVICE_UNAVAILABLE,
            {"status": "unhealthy", "reason": status.reason},
            include_body=include_body,
        )

    def _send_json(
        self,
        status_code: HTTPStatus,
        payload: dict[str, str],
        *,
        include_body: bool,
    ) -> None:
        "Serialize a JSON response payload while ignoring early client disconnects"

        body = json.dumps(payload).encode("utf-8")
        try:
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()

            if include_body:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            log.debug("healthcheck client disconnected before response completed")

    @override
    def log_message(self, format: str, *args: object) -> None:
        # route stdlib access logs to DEBUG instead of printing every probe to stderr
        log.debug(format, *args)


class HealthcheckServer:
    """
    Lightweight background HTTP server exposing a standalone DBOS worker healthcheck endpoint.

    Runs stdlib `ThreadingHTTPServer` on a daemon thread so probes never block worker
    execution and the server never prevents process exit.
    """

    def __init__(
        self,
        *,
        stop_event: threading.Event | None = None,
        ready_event: threading.Event | None = None,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        path: str = DEFAULT_PATH,
        health_check: Callable[[], HealthStatus] | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._path = _normalize_path(path)
        self._health_check = (
            health_check
            if health_check is not None
            else lambda: check_worker_health(stop_event, ready_event=ready_event)
        )
        self._httpd: _HealthcheckHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        if self._httpd is not None:
            return self._httpd.server_port

        return self._port

    @property
    def path(self) -> str:
        return self._path

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> Self:
        "Bind the HTTP socket and start serving healthcheck requests on a daemon thread"

        if self._httpd is not None:
            return self

        httpd = _HealthcheckHTTPServer(
            (self._host, self._port),
            self._path,
            self._health_check,
        )
        thread = threading.Thread(
            target=httpd.serve_forever,
            name=SERVER_THREAD_NAME,
            daemon=True,
        )
        thread.start()

        self._httpd = httpd
        self._thread = thread
        log.info(
            "dbos healthcheck server listening on %s:%s%s",
            self._host,
            httpd.server_port,
            self._path,
        )

        return self

    def stop(self) -> None:
        "Shut down the HTTP server and release its listening socket"

        httpd = self._httpd
        thread = self._thread
        self._httpd = None
        self._thread = None

        if httpd is None:
            return

        httpd.shutdown()
        httpd.server_close()

        if thread is not None and thread.is_alive():
            thread.join(timeout=SHUTDOWN_JOIN_TIMEOUT_SEC)

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.stop()


def start_healthcheck_server(
    *,
    stop_event: threading.Event | None = None,
    ready_event: threading.Event | None = None,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    path: str = DEFAULT_PATH,
    health_check: Callable[[], HealthStatus] | None = None,
) -> HealthcheckServer:
    "Create and start a background HealthcheckServer for a standalone DBOS worker"

    return HealthcheckServer(
        stop_event=stop_event,
        ready_event=ready_event,
        host=host,
        port=port,
        path=path,
        health_check=health_check,
    ).start()
