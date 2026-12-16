"""
Static checks that public signatures stay explicit.

Pytest does not collect this module: nothing here is named test_*.
ty still checks it.
"""

import threading
from typing import assert_type

import dbos_healthcheck
from dbos_healthcheck import (
    DEFAULT_HOST,
    DEFAULT_PATH,
    DEFAULT_PORT,
    HealthcheckServer,
    HealthStatus,
    check_worker_health,
    is_worker_healthy,
    start_healthcheck_server,
)
from dbos_healthcheck.version import get_version, is_local_source_checkout


def assert_public_api_types() -> None:
    "Verify public API types with static assert_type checks"

    assert_type(dbos_healthcheck.__version__, str)
    assert_type(get_version(), str)
    assert_type(is_local_source_checkout(), bool)

    assert_type(DEFAULT_HOST, str)
    assert_type(DEFAULT_PORT, int)
    assert_type(DEFAULT_PATH, str)

    stop_event = threading.Event()
    ready_event = threading.Event()
    status = check_worker_health(stop_event)
    assert_type(status, HealthStatus)
    assert_type(status.healthy, bool)
    assert_type(status.reason, str)
    assert_type(is_worker_healthy(stop_event), bool)

    ready_status = check_worker_health(stop_event, ready_event=ready_event)
    assert_type(ready_status, HealthStatus)
    assert_type(is_worker_healthy(stop_event, ready_event=ready_event), bool)

    server = start_healthcheck_server(stop_event=stop_event)
    assert_type(server, HealthcheckServer)
    assert_type(
        HealthcheckServer(stop_event=stop_event, ready_event=ready_event),
        HealthcheckServer,
    )
    assert_type(
        start_healthcheck_server(stop_event=stop_event, ready_event=ready_event),
        HealthcheckServer,
    )
    assert_type(server.host, str)
    assert_type(server.port, int)
    assert_type(server.path, str)
    assert_type(server.is_running, bool)
    assert_type(server.start(), HealthcheckServer)
    assert_type(server.stop(), None)
