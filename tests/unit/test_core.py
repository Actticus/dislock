import pytest

import dislock.core as core
from dislock.core import (
    LeaseLock,
    LeaseRenewer,
    LockContext,
    ScheduleLock,
    acquire_locks,
    build_locks,
    normalize_lock_strategies,
    parse_table_name,
    resolve_jitter_delay,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("", ["key_value"]),
        ("locks.dislock", ["locks", "dislock"]),
    ],
)
def test_parse_table_name(raw, expected):
    assert parse_table_name(raw) == expected


def test_normalize_lock_strategies_puts_schedule_before_lease():
    assert normalize_lock_strategies(["lease", "schedule"]) == ("schedule", "lease")


@pytest.mark.parametrize(
    ("max_seconds", "sample", "expected"),
    [
        (0.0, 0.5, 0.0),
        (-1.0, 0.5, 0.0),
        (30.0, 0.0, 0.0),
        (30.0, 0.5, 15.0),
        (30.0, 0.999, 29.97),
    ],
)
def test_resolve_jitter_delay__maps_sample_into_window(max_seconds, sample, expected):
    assert resolve_jitter_delay(max_seconds, sample) == pytest.approx(expected)


def test_acquire_locks__jitters_before_entering_locks(monkeypatch):
    order = []

    monkeypatch.setattr(core, "apply_startup_jitter", lambda max_seconds: order.append(("jitter", max_seconds)))
    monkeypatch.setattr(core, "build_locks", lambda context, strategies: [])

    context = LockContext(
        url="postgresql://example",
        table_parts=["key_value"],
        lock_key="demo",
        owner="host:1",
        jitter_max_seconds=12.0,
    )

    with acquire_locks(context, ["schedule"]):
        order.append(("body", None))

    assert order == [("jitter", 12.0), ("body", None)]


def test_apply_startup_jitter__sleeps_resolved_delay(monkeypatch):
    slept = []

    monkeypatch.setattr(core.random, "random", lambda: 0.5)
    monkeypatch.setattr(core, "sleep", slept.append)

    assert core.apply_startup_jitter(10.0) == 5.0
    assert slept == [5.0]


def test_apply_startup_jitter__zero_max_does_not_sleep(monkeypatch):
    slept = []

    monkeypatch.setattr(core.random, "random", lambda: 0.5)
    monkeypatch.setattr(core, "sleep", slept.append)

    assert core.apply_startup_jitter(0.0) == 0.0
    assert slept == []


def test_build_locks_puts_schedule_lock_before_lease_lock():
    context = LockContext(
        url="postgresql://example",
        table_parts=["key_value"],
        lock_key="demo",
        owner="host:1",
        run_ttl_seconds=60.0,
        lease_interval_seconds=10.0,
    )

    locks = build_locks(context, ["lease", "schedule"])

    assert [type(lock) for lock in locks] == [ScheduleLock, LeaseLock]


def test_lease_renewer_reuses_single_connection(monkeypatch):
    class FakeConnection:
        def __init__(self, autocommit):
            self.autocommit = autocommit
            self.commit_calls = 0
            self.rollback_calls = 0
            self.closed = False

        def commit(self):
            self.commit_calls += 1

        def rollback(self):
            self.rollback_calls += 1

        def close(self):
            self.closed = True

    class FakeStopEvent:
        def __init__(self, waits):
            self._waits = iter(waits)

        def is_set(self) -> bool:
            return False

        def wait(self, _timeout):
            return next(self._waits)

    connections = []
    renewed_connections = []

    def fake_connect(dsn, autocommit):
        assert dsn == "postgresql://example"
        conn = FakeConnection(autocommit)
        connections.append(conn)
        return conn

    def fake_renew_lease(conn, table_parts, key, ttl_seconds, owner_value):
        renewed_connections.append(conn)
        assert table_parts == ["key_value"]
        assert key == "lease-key"
        assert ttl_seconds == 30.0
        assert owner_value == "owner-1"
        return True

    monkeypatch.setattr("dislock.core.psycopg", type("FakePsycopg", (), {"connect": staticmethod(fake_connect)}))
    monkeypatch.setattr("dislock.core.renew_lease", fake_renew_lease)

    renewer = LeaseRenewer(
        dsn="postgresql://example",
        table_parts=["key_value"],
        run_key="lease-key",
        ttl_seconds=30.0,
        owner_value="owner-1",
        interval_seconds=1.0,
        stop_event=FakeStopEvent([False, False, True]),
    )

    renewer.run()

    assert renewer.ok is True
    assert len(connections) == 1
    assert renewed_connections == [connections[0], connections[0]]
    assert connections[0].autocommit is False
    assert connections[0].commit_calls == 2
    assert connections[0].rollback_calls == 1
    assert connections[0].closed is True


def test_lease_renewer_marks_not_ok_when_monotonic_deadline_is_missed(monkeypatch):
    class FakeConnection:
        def __init__(self, autocommit):
            self.autocommit = autocommit
            self.commit_calls = 0
            self.rollback_calls = 0
            self.closed = False

        def commit(self):
            self.commit_calls += 1

        def rollback(self):
            self.rollback_calls += 1

        def close(self):
            self.closed = True

    class FakeStopEvent:
        def is_set(self) -> bool:
            return False

        def wait(self, _timeout):
            return False

    def fake_connect(_dsn, autocommit):
        return FakeConnection(autocommit)

    def fake_renew_lease(**_kwargs):
        return True

    clock_values = iter([100.0, 100.2, 101.4])

    monkeypatch.setattr("dislock.core.psycopg", type("FakePsycopg", (), {"connect": staticmethod(fake_connect)}))
    monkeypatch.setattr("dislock.core.renew_lease", fake_renew_lease)

    renewer = LeaseRenewer(
        dsn="postgresql://example",
        table_parts=["key_value"],
        run_key="lease-key",
        ttl_seconds=1.0,
        owner_value="owner-1",
        interval_seconds=0.2,
        stop_event=FakeStopEvent(),
    )
    renewer._clock = lambda: next(clock_values)

    renewer.run()

    assert renewer.ok is False
