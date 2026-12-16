[![Release Notes](https://img.shields.io/github/release/iloveitaly/dbos-healthcheck)](https://github.com/iloveitaly/dbos-healthcheck/releases)
[![Downloads](https://static.pepy.tech/badge/dbos-healthcheck/month)](https://pepy.tech/project/dbos-healthcheck)
![GitHub CI Status](https://github.com/iloveitaly/dbos-healthcheck/actions/workflows/build_and_publish.yml/badge.svg)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

# dbos-healthcheck

`dbos-healthcheck` provides an HTTP healthcheck server for standalone [DBOS](https://www.dbos.dev/) background workers, such as worker containers on Dokku, Docker, or Kubernetes.

It runs Python's stdlib `http.server.ThreadingHTTPServer` on a daemon thread (listening on `0.0.0.0:9000/healthcheck` by default). On each request, it:

1. Returns `503` immediately once `stop_event` is set or `DBOS.destroy()` begins draining.
2. Checks that DBOS is initialized and launched, that all core background threads (notification listener, notifier when Postgres `LISTEN/NOTIFY` is enabled, queue manager, background jobs, dynamic scheduler, and background event loop) have started and remain alive, and — when `ready_event` is supplied — that post-launch queue and schedule registration has completed.
3. Acquires an internal lock (with a `3.0s` wait timeout) and runs a bounded `SELECT 1` probe against the DBOS `queues` table directly on `sys_db.engine` (with `SET LOCAL statement_timeout = '3000ms'` on Postgres), capping concurrent probe checkouts at one connection and failing fast during outages without entering `DBOS.list_queues()`'s `@db_retry()` loop.

This package is meant for dedicated standalone DBOS worker processes. It does not support DBOS runtimes embedded inside an async web server.

## Installation

```bash
uv add dbos-healthcheck
```

## Usage

```python
import signal
import threading
from types import FrameType

from dbos import DBOS
from dbos_healthcheck import start_healthcheck_server


def run_worker() -> None:
    stop_event = threading.Event()
    ready_event = threading.Event()

    def request_shutdown(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    # Start before DBOS.launch() to return 503 during startup/migrations/registration, 200 once ready, and 503 while draining
    with start_healthcheck_server(stop_event=stop_event, ready_event=ready_event):
        DBOS(
            config={
                "name": "worker",
                "system_database_url": ...,
            }
        )
        DBOS.launch()
        DBOS.register_queue("default")
        ready_event.set()

        try:
            stop_event.wait()
        finally:
            DBOS.destroy(workflow_completion_timeout_sec=20)
```

### Configuration

`start_healthcheck_server(...)` and `HealthcheckServer(...)` accept:

- `stop_event`: optional `threading.Event` signaling graceful shutdown (`None` by default)
- `ready_event`: optional `threading.Event` gating `200 OK` until post-launch setup such as `DBOS.register_queue(...)` or `DBOS.apply_schedules(...)` finishes (`None` by default)
- `host`: bind address (default `"0.0.0.0"`)
- `port`: bind port (default `9000`)
- `path`: HTTP endpoint path (default `"/healthcheck"`)
- `health_check`: optional `Callable[[], HealthStatus]` to customize or extend the check

DBOS already configures a `10s` Postgres `connect_timeout` by default (which you can override with `?connect_timeout=5` on `system_database_url`), and the healthcheck probe adds a `3000ms` Postgres `statement_timeout` plus a `3.0s` lock wait timeout on concurrent probe checkouts.

The server handles `GET` and `HEAD` requests:

- Healthy: `200 OK` with `{"status": "ok"}`
- Unhealthy: `503 Service Unavailable` with `{"status": "unhealthy", "reason": "..."}`
- Other paths: `404 Not Found` with `{"status": "not_found"}`

### Dokku `app.json` example

```json
{
  "healthchecks": {
    "worker": [
      {
        "type": "startup",
        "name": "worker check",
        "path": "/healthcheck",
        "port": 9000,
        "attempts": 5,
        "delay": 5,
        "wait": 5,
        "timeout": 30
      }
    ]
  }
}
```

### Direct health check API

```python
from dbos_healthcheck import check_worker_health, is_worker_healthy

status = check_worker_health(stop_event, ready_event=ready_event)
# HealthStatus(healthy=True, reason="ok")

healthy, reason = check_worker_health(stop_event, ready_event=ready_event)
ok = is_worker_healthy(stop_event, ready_event=ready_event)
```

---

*This project was created from [iloveitaly/python-package-template](https://github.com/iloveitaly/python-package-template)*
