# dislock

`dislock` is a small PostgreSQL-backed distributed lock library and CLI for cron jobs and one-off commands.

It supports two complementary lock modes:

- `slot`: allows long-running jobs to overlap across schedule slots, but prevents duplicate starts within the same slot
- `lease`: prevents overlaps entirely by holding a renewable runtime lock until the command exits

## Features

- library API for embedding lock logic in Python code
- CLI entrypoint for wrapping any shell command
- PostgreSQL `INSERT ... ON CONFLICT` based lock acquisition
- renewable runtime leases for long-running jobs
- configurable table name, lease TTL, and heartbeat interval

## Installation

```bash
pip install dislock
```

Or from the repository:

```bash
pip install -e .
```

## Required PostgreSQL schema

Create a table with a unique `key`:

```sql
CREATE TABLE key_value (
    key text PRIMARY KEY,
    value text NOT NULL,
    expire_at timestamptz NOT NULL
);
```

You can point `dislock` to a different table through `LOCK_TABLE`. Both `table` and `schema.table` are supported.

## CLI usage

```bash
export DATABASE_URL="postgresql://user:pass@localhost:5432/app"
export LOCK_KEY="daily-report"
export CRON_SCHEDULE="0 3 * * *"

dislock DATABASE_URL python3 worker.py
```

### Environment variables

- `LOCK_KEY` (required): logical lock namespace
- `CRON_SCHEDULE` (required for `slot`): cron expression used to calculate the next slot boundary
- `LOCK_STRATEGY` (optional): `slot`, `lease`, or `slot,lease`; default is `slot`
- `LOCK_TABLE` (optional): lock table name; default is `key_value`
- `RUN_LOCK_TTL_SECONDS` (optional): lease TTL in seconds; default is `60`
- `LOCK_LEASE_INTERVAL` (optional): heartbeat interval in seconds
- `CRONJOB_LOCK_LOG_LEVEL` (optional): `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`

### Exit codes

- `0`: command succeeded, or lock was already held by another process
- `1`: unexpected runtime failure
- `2`: invalid configuration or CLI usage

## Python API

```python
from datetime import datetime, timedelta

from dislock import LockContext, run_with_locks

context = LockContext(
    url="postgresql://user:pass@localhost:5432/app",
    table_parts=["key_value"],
    lock_key="daily-report",
    owner="host:12345",
    next_run_time=datetime.utcnow() + timedelta(hours=1),
)

exit_code = run_with_locks(
    ["python3", "worker.py"],
    context=context,
    strategies=("slot",),
)
```

For direct lock management, `SlotLock` and `LeaseLock` are also exported from the package.

## Development

Run the unit test suite:

```bash
pytest -v
```

Run the full test suite against PostgreSQL with Docker Compose:

```bash
docker compose -f docker-compose.tests.yml up --abort-on-container-exit --exit-code-from tests
```

This starts a disposable PostgreSQL container, installs the project into a test runner container, and executes all tests.

## License

MIT
