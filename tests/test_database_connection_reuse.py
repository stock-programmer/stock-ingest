"""Connection reuse must preserve transaction and failure boundaries."""

from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest

from stock_ingest.storage import Database


class Connection:
    def __init__(self, *, commit_error=None):
        self.closed = False
        self.commit_error = commit_error
        self.in_transaction = False
        self.commits = self.rollbacks = self.transactions = 0
        self.commands = []

    @contextmanager
    def transaction(self):
        assert not self.in_transaction
        self.in_transaction = True
        self.transactions += 1
        try:
            yield self
            if self.commit_error:
                raise self.commit_error
        except BaseException:
            self.rollbacks += 1
            raise
        else:
            self.commits += 1
        finally:
            self.in_transaction = False

    def execute(self, statement, params=None):
        assert self.in_transaction
        self.commands.append(statement.as_string() if hasattr(statement, "as_string") else statement)
        return SimpleNamespace(fetchall=lambda: [])

    def close(self):
        self.closed = True


def connector(monkeypatch, connections):
    connect = Mock(side_effect=connections)
    monkeypatch.setattr("stock_ingest.storage.psycopg.connect", connect)
    return connect


def test_reuses_one_connection_but_commits_each_stock_before_next_request(monkeypatch):
    connection = Connection()
    connect = connector(monkeypatch, [connection])
    db = Database("test-only")
    for _ in range(5):
        with db._connection() as leased:
            assert leased is connection and connection.in_transaction
        assert not connection.in_transaction
    assert connect.call_count == 1
    assert connect.call_args.kwargs["autocommit"] is True
    assert connection.commits == 5
    assert not connection.closed
    db.close()
    db.close()
    assert connection.closed


def test_failed_stock_rolls_back_without_poisoning_next_transaction(monkeypatch):
    connection = Connection()
    connect = connector(monkeypatch, [connection])
    db = Database("test-only")
    with pytest.raises(ValueError, match="invalid evidence"):
        with db._connection():
            raise ValueError("invalid evidence")
    assert connection.rollbacks == 1 and not connection.in_transaction
    with db._connection():
        pass
    assert connect.call_count == 1 and connection.commits == 1
    db.close()


@pytest.mark.parametrize("failure", [
    psycopg.OperationalError("transport unavailable"),
    psycopg.InterfaceError("connection closed"),
    psycopg.errors.QueryCanceled("statement canceled"),
])
def test_server_failure_discards_connection_without_replaying_body(monkeypatch, failure):
    first, second = Connection(), Connection()
    connect = connector(monkeypatch, [first, second])
    db = Database("test-only")
    writes = []
    with pytest.raises(type(failure)):
        with db._connection():
            writes.append("attempted write")
            raise failure
    assert writes == ["attempted write"] and first.closed
    assert connect.call_count == 1
    with db._connection() as leased:
        assert leased is second
    assert connect.call_count == 2
    db.close()


def test_uncertain_commit_is_not_retried(monkeypatch):
    connection = Connection(commit_error=psycopg.OperationalError("commit reply lost"))
    connect = connector(monkeypatch, [connection])
    db = Database("test-only")
    attempts = []
    with pytest.raises(psycopg.OperationalError, match="commit reply lost"):
        with db._connection():
            attempts.append(1)
    assert attempts == [1] and connect.call_count == 1 and connection.closed


def test_closed_connection_is_replaced_and_close_allows_explicit_reuse(monkeypatch):
    first, second, third = Connection(), Connection(), Connection()
    connect = connector(monkeypatch, [first, second, third])
    db = Database("test-only")
    with db._connection():
        pass
    first.close()
    with db._connection() as leased:
        assert leased is second
    db.close()
    with db._connection() as leased:
        assert leased is third
    assert connect.call_count == 3
    db.close()


def test_monitor_uses_same_connection_with_separate_read_only_transactions(monkeypatch):
    connection = Connection()
    connect = connector(monkeypatch, [connection])
    db = Database("test-only")
    db.monitor_symbols()
    db.monitor_symbols()
    assert connect.call_count == 1 and connect.call_args.kwargs["connect_timeout"] == 3
    assert connection.commits == 2
    assert connection.commands.count("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY") == 2
    assert connection.commands.count("SET LOCAL statement_timeout = '10000ms'") == 2
    db.close()


def test_threads_never_share_an_active_transaction(monkeypatch):
    connection = Connection()
    connect = connector(monkeypatch, [connection])
    db = Database("test-only")
    first_entered, release_first, second_started, second_entered = Event(), Event(), Event(), Event()

    def first():
        with db._connection():
            first_entered.set()
            assert release_first.wait(3)

    def second():
        second_started.set()
        with db._connection():
            second_entered.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        a = executor.submit(first)
        assert first_entered.wait(3)
        b = executor.submit(second)
        assert second_started.wait(3)
        try:
            assert not second_entered.wait(0.05)
        finally:
            release_first.set()
        a.result(timeout=3)
        b.result(timeout=3)
    assert connection.commits == 2 and connect.call_count == 1
    db.close()
