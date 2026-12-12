[![Release Notes](https://img.shields.io/github/release/iloveitaly/dbos-healthcheck)](https://github.com/iloveitaly/dbos-healthcheck/releases)
[![Downloads](https://static.pepy.tech/badge/dbos-healthcheck/month)](https://pepy.tech/project/dbos-healthcheck)
![GitHub CI Status](https://github.com/iloveitaly/dbos-healthcheck/actions/workflows/build_and_publish.yml/badge.svg)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

# dbos-healthcheck

Lightweight drop-in HTTP healthcheck server for standalone [DBOS](https://www.dbos.dev/) background workers (e.g. dedicated worker containers on Dokku, Docker, or Kubernetes).

Uses Python's stdlib `http.server.ThreadingHTTPServer` on a daemon thread (default `0.0.0.0:9000/healthcheck`) and checks three layers on each probe:

1. **Graceful shutdown**: returns `503` immediately when `stop_event` is set or `DBOS.destroy()` begins draining.
2. **DBOS runtime & background threads**: verifies DBOS is initialized, launched, and its background threads (notification listener, notifier when Postgres `LISTEN/NOTIFY` is enabled, queue manager, background jobs, scheduler, and background event loop) are alive.
3. **System database reachability**: executes `DBOS.list_queues()` to verify Postgres and the DBOS system schema are reachable.

> Intended for dedicated standalone DBOS worker processes, not DBOS runtimes embedded inside an async web server.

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

    def request_shutdown(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    # Start before DBOS.launch() to return 503 during startup/migrations, 200 once ready, and 503 while draining
    with start_healthcheck_server(stop_event=stop_event):
        DBOS(config=...)
        DBOS.launch()

        try:
            stop_event.wait()
        finally:
            DBOS.destroy(workflow_completion_timeout_sec=20)
```

### Configuration

`start_healthcheck_server(...)` and `HealthcheckServer(...)` accept:

- `stop_event`: optional `threading.Event` signaling graceful shutdown (`None` by default)
- `host`: bind address (default `"0.0.0.0"`)
- `port`: bind port (default `9000`)
- `path`: HTTP endpoint path (default `"/healthcheck"`)
- `health_check`: optional `Callable[[], HealthStatus]` to customize or extend the check

Both `GET` and `HEAD` requests are supported:

- Healthy: `200 OK` with `{"status": "ok"}`
- Unhealthy: `503 Service Unavailable` with `{"status": "unhealthy", "reason": "..."}`
- Other paths: `404 Not Found` with `{"status": "not_found"}`

### Dokku `app.json` Example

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

### Direct Health Check API

```python
from dbos_healthcheck import check_worker_health, is_worker_healthy

status = check_worker_health(stop_event)
# HealthStatus(healthy=True, reason="ok")

healthy, reason = check_worker_health(stop_event)
ok = is_worker_healthy(stop_event)
```

---

*This project was created from [iloveitaly/python-package-template](https://github.com/iloveitaly/python-package-template)*
