"""Connection lifecycle tests without a database or network access."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from unittest.mock import Mock

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row, tuple_row

from stock_ingest.board_storage import BoardDatabase


class Connection:
    """Record transaction boundaries, including an ambiguous commit failure."""

    def __init__(self, committed=None, *, commit_error=None, close_error=None):
        self.closed = False
        self.broken = False
        self.committed = committed if committed is not None else []
        self.commit_error = commit_error
        self.close_error = close_error
        self.pending = None
        self.events = []

    @contextmanager
    def transaction(self):
        assert self.pending is None, "Operations must not share a transaction"
        self.events.append("begin")
        self.pending = []
        try:
            yield
        except BaseException:
            self.events.append("rollback")
            raise
        else:
            # Model the server committing but its acknowledgement being lost.
            self.committed.extend(self.pending)
            self.events.append("commit")
            if self.commit_error:
                raise self.commit_error
        finally:
            self.pending = None

    def execute(self, query, params=None):
        assert self.pending is not None, "SQL must run inside a transaction"
        query = query.as_string() if isinstance(query, sql.Composable) else query
        self.events.append(query)
        if query == "write":
            self.pending.append(params)
        if query == "fail":
            raise psycopg.OperationalError("connection lost during execution")

    def close(self):
        self.events.append("close")
        self.closed = True
        if self.close_error:
            raise self.close_error


class LockConnection(Connection):
    def __init__(self, *, acquired=True, fail_query=None):
        super().__init__()
        self.acquired = acquired
        self.fail_query = fail_query

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def execute(self, query, params=None):
        assert self.pending is None, "Session locks must not hold a transaction"
        self.events.append(query)
        if query == self.fail_query:
            raise psycopg.OperationalError("lock connection lost")
        return self

    def fetchone(self):
        return (self.acquired,)


@pytest.fixture
def db():
    instance = BoardDatabase("unused", schema="sector_test")
    yield instance
    instance.close()


def connect_mock(monkeypatch, *outcomes):
    connect = Mock(side_effect=outcomes)
    monkeypatch.setattr("stock_ingest.board_storage.psycopg.connect", connect)
    return connect


def test_successful_operations_reuse_connection_and_commit_independently(db, monkeypatch):
    conn = Connection()
    connect = connect_mock(monkeypatch, conn)
    for value in ("first", "second"):
        with db._connection() as leased:
            assert leased is conn
            leased.execute("write", value)
        assert conn.pending is None  # No transaction during source HTTP work.
    assert conn.committed == ["first", "second"]
    assert conn.events == ["begin", 'SET LOCAL search_path TO "sector_test"', "write", "commit"] * 2
    connect.assert_called_once_with("unused", row_factory=dict_row, connect_timeout=30, autocommit=True)
    assert not conn.closed


def test_only_connection_establishment_is_retried_once(db, monkeypatch):
    conn = Connection()
    connect = connect_mock(monkeypatch, psycopg.OperationalError("timeout"), conn)
    with db._connection() as leased:
        leased.execute("write", "once")
    assert connect.call_count == 2
    assert conn.committed == ["once"]


def test_second_connection_failure_is_returned_without_unbounded_retry(db, monkeypatch):
    failure = psycopg.OperationalError("still unavailable")
    connect = connect_mock(monkeypatch, psycopg.OperationalError("timeout"), failure)
    with pytest.raises(psycopg.OperationalError) as caught:
        with db._connection():
            pytest.fail("No transaction can start without a connection")
    assert caught.value is failure
    assert connect.call_count == 2
    assert db._shared_connection is None


def test_permanent_connection_errors_are_not_retried(db, monkeypatch):
    connect = connect_mock(monkeypatch, psycopg.errors.InvalidPassword("authentication failed"))
    with pytest.raises(psycopg.errors.InvalidPassword):
        with db._connection():
            pytest.fail("Invalid credentials cannot open a transaction")
    assert connect.call_count == 1


def test_failed_operation_rolls_back_and_next_explicit_operation_reconnects(db, monkeypatch):
    committed = []
    first, replacement = Connection(committed), Connection(committed)
    connect = connect_mock(monkeypatch, first, replacement)
    with db._connection() as conn:
        conn.execute("write", "published")
    with pytest.raises(psycopg.OperationalError):
        with db._connection() as conn:
            conn.execute("write", "uncommitted")
            conn.execute("fail")
    assert connect.call_count == 1  # No retry of the failing operation.
    assert first.events[-2:] == ["rollback", "close"]
    assert db._shared_connection is None
    assert committed == ["published"]
    with db._connection() as conn:
        conn.execute("write", "next operation")
    assert connect.call_count == 2
    assert committed == ["published", "next operation"]


def test_uncertain_commit_is_never_replayed(db, monkeypatch):
    failure = psycopg.OperationalError("commit acknowledgement lost")
    conn = Connection(commit_error=failure)
    connect = connect_mock(monkeypatch, conn)
    with pytest.raises(psycopg.OperationalError) as caught:
        with db._connection() as leased:
            leased.execute("write", "may already be committed")
    assert caught.value is failure
    assert conn.committed == ["may already be committed"]
    assert conn.events.count("write") == 1
    assert conn.events[-2:] == ["commit", "close"]
    assert connect.call_count == 1
    assert db._shared_connection is None


@pytest.mark.parametrize("stage", ["begin", "search_path"])
def test_transaction_setup_failure_is_not_a_connection_retry(db, monkeypatch, stage):
    failure = psycopg.OperationalError("transaction setup disconnected")
    conn = Connection()
    connect = connect_mock(monkeypatch, conn)
    if stage == "begin":
        conn.transaction = Mock(side_effect=failure)
    else:
        conn.execute = Mock(side_effect=failure)
    with pytest.raises(psycopg.OperationalError) as caught:
        with db._connection():
            pytest.fail("The operation must not run after transaction setup fails")
    assert caught.value is failure
    assert connect.call_count == 1
    assert conn.closed
    assert db._shared_connection is None


@pytest.mark.parametrize("failure", [ValueError("invalid operation"), KeyboardInterrupt()])
def test_non_database_errors_also_rollback_and_discard_connection(db, monkeypatch, failure):
    conn = Connection(close_error=RuntimeError("cleanup failure"))
    connect_mock(monkeypatch, conn)
    with pytest.raises(type(failure)) as caught:
        with db._connection() as leased:
            leased.execute("write", "uncommitted")
            raise failure
    assert caught.value is failure
    assert conn.committed == []
    assert conn.events[-2:] == ["rollback", "close"]
    assert db._shared_connection is None


@pytest.mark.parametrize("state", ["closed", "broken"])
def test_stale_connections_are_replaced_before_the_next_operation(db, monkeypatch, state):
    stale, replacement = Connection(), Connection()
    setattr(stale, state, True)
    db._shared_connection = stale
    connect = connect_mock(monkeypatch, replacement)
    with db._connection() as conn:
        assert conn is replacement
    assert stale.closed
    assert connect.call_count == 1


def test_close_is_idempotent_and_a_later_operation_can_reconnect(db, monkeypatch):
    first, replacement = Connection(), Connection()
    connect = connect_mock(monkeypatch, first, replacement)
    with db._connection():
        pass
    db.close()
    db.close()
    assert first.events.count("close") == 1
    with db._connection() as conn:
        assert conn is replacement
    assert connect.call_count == 2


def test_concurrent_operations_are_serialized_into_separate_transactions(db, monkeypatch):
    conn = Connection()
    connect = connect_mock(monkeypatch, conn)
    first_entered, release_first, second_requested, second_entered = (Event() for _ in range(4))

    def first_operation():
        with db._connection() as leased:
            leased.execute("write", "first")
            first_entered.set()
            assert release_first.wait(5)

    def second_operation():
        second_requested.set()
        with db._connection() as leased:
            second_entered.set()
            leased.execute("write", "second")

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(first_operation)
        try:
            assert first_entered.wait(5)
            second = pool.submit(second_operation)
            assert second_requested.wait(5)
            assert not second_entered.wait(0.05)
        finally:
            release_first.set()
        first.result(timeout=5)
        second.result(timeout=5)
    assert conn.committed == ["first", "second"]
    assert conn.events.count("begin") == conn.events.count("commit") == 2
    assert connect.call_count == 1


def test_advisory_lock_retries_establishment_once_and_keeps_an_independent_session(db, monkeypatch):
    shared, lock = Connection(), LockConnection()
    connect = connect_mock(monkeypatch, shared, psycopg.OperationalError("timeout"), lock)
    with db._connection():
        pass
    with db.advisory_lock():
        assert db._shared_connection is shared
        assert not lock.closed
        with db._connection() as conn:
            conn.execute("write", "while session lock is held")
        assert conn.pending is None
        assert lock.pending is None
    assert connect.call_count == 3
    for call in connect.call_args_list[1:]:
        assert call.kwargs == {"row_factory": tuple_row, "connect_timeout": 30, "autocommit": True}
    assert lock.events == ["SELECT pg_try_advisory_lock(%s)", "SELECT pg_advisory_unlock(%s)", "close"]
    assert shared.committed == ["while session lock is held"]
    assert not shared.closed


def test_advisory_lock_connection_retry_is_bounded(db, monkeypatch):
    connect = connect_mock(monkeypatch, psycopg.OperationalError("timeout"),
                           psycopg.OperationalError("still unavailable"))
    with pytest.raises(psycopg.OperationalError):
        with db.advisory_lock():
            pytest.fail("No work may begin without a lock connection")
    assert connect.call_count == 2


def test_advisory_lock_contention_does_not_retry_or_run_work(db, monkeypatch):
    conn = LockConnection(acquired=False)
    connect = connect_mock(monkeypatch, conn)
    with pytest.raises(RuntimeError, match="already running"):
        with db.advisory_lock():
            pytest.fail("Another worker holds this lock")
    assert connect.call_count == 1
    assert conn.events == ["SELECT pg_try_advisory_lock(%s)", "close"]


@pytest.mark.parametrize("stage", ["acquire", "body", "release"])
def test_advisory_lock_failure_never_replays_locked_work(db, monkeypatch, stage):
    fail_query = {"acquire": "SELECT pg_try_advisory_lock(%s)",
                  "release": "SELECT pg_advisory_unlock(%s)"}.get(stage)
    lock = LockConnection(fail_query=fail_query)
    connect = connect_mock(monkeypatch, lock)
    completed_work = []
    with pytest.raises(psycopg.OperationalError):
        with db.advisory_lock():
            completed_work.append("may already have been published")
            if stage == "body":
                raise psycopg.OperationalError("write result unknown")
    assert len(completed_work) == (0 if stage == "acquire" else 1)
    assert connect.call_count == 1
    assert lock.closed
    assert lock.events.count("SELECT pg_try_advisory_lock(%s)") == 1
