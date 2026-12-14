from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest

from stock_ingest import pg_health


# Synthetic marker for checking redaction in error paths.
SECRET_DSN = "dbname=test host=example.invalid user=test password=never-print-this"


class FakeConnection:
    def __init__(self, error=None, row=(1,)):
        self.error = error
        self.row = row
        self.closed = False
        self.statements = []

    def execute(self, statement):
        self.statements.append(statement)
        if self.error:
            raise self.error
        return self

    def fetchone(self):
        return self.row

    def close(self):
        self.closed = True


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setattr(pg_health.Config, "load", lambda path: SimpleNamespace(database_dsn=SECRET_DSN))


def test_probe_only_selects_one_with_read_only_and_explicit_timeouts(configured, monkeypatch):
    connection = FakeConnection()
    calls = []

    def connect(dsn, **kwargs):
        calls.append((dsn, kwargs))
        return connection

    monkeypatch.setattr(pg_health.psycopg, "connect", connect)
    result = pg_health.check_health(Path("config.json"), connect_timeout=7, query_timeout=6, check_id="one-check")
    assert result["status"] == "healthy"
    assert result["check_id"] == "one-check"
    assert result["connect_ms"] >= 0 and result["query_ms"] >= 0
    assert connection.statements == ["SELECT 1"]
    assert connection.closed
    assert calls[0][0] == SECRET_DSN
    assert calls[0][1]["connect_timeout"] == 7
    assert calls[0][1]["autocommit"] is True
    assert "default_transaction_read_only=on" in calls[0][1]["options"]
    assert "statement_timeout=6000" in calls[0][1]["options"]
    assert SECRET_DSN not in json.dumps(result)


@pytest.mark.parametrize("error,kind", [
    (psycopg.errors.ConnectionTimeout(SECRET_DSN), "connect_timeout"),
    (psycopg.OperationalError(SECRET_DSN), "connect_error"),
])
def test_connection_failures_are_classified_without_credentials(configured, monkeypatch, error, kind):
    def connect(*args, **kwargs):
        raise error

    monkeypatch.setattr(pg_health.psycopg, "connect", connect)
    result = pg_health.check_health(Path("config.json"))
    assert result["status"] == "unhealthy"
    assert result["failure_kind"] == kind
    assert result["query_ms"] is None
    assert "never-print-this" not in json.dumps(result)


def test_query_timeout_is_distinct_and_connection_is_closed(configured, monkeypatch):
    connection = FakeConnection(error=psycopg.errors.QueryCanceled(SECRET_DSN))
    monkeypatch.setattr(pg_health.psycopg, "connect", lambda *args, **kwargs: connection)
    result = pg_health.check_health(Path("config.json"))
    assert result["failure_kind"] == "query_timeout"
    assert result["stage"] == "query"
    assert result["sqlstate"] == "57014"
    assert connection.closed
    assert "never-print-this" not in json.dumps(result)


def test_config_error_is_sanitized(monkeypatch):
    def load(path):
        raise ValueError(SECRET_DSN)

    monkeypatch.setattr(pg_health.Config, "load", load)
    result = pg_health.check_health(Path("config.json"))
    assert result["failure_kind"] == "configuration_error"
    assert result["error_type"] == "ValueError"
    assert "never-print-this" not in json.dumps(result)


def test_unexpected_select_result_is_not_healthy(configured, monkeypatch):
    monkeypatch.setattr(pg_health.psycopg, "connect", lambda *args, **kwargs: FakeConnection(row=None))
    assert pg_health.check_health(Path("config.json"))["failure_kind"] == "unexpected_result"


def test_cli_atomically_replaces_stale_record_with_current_id(configured, monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(pg_health.psycopg, "connect", lambda *args, **kwargs: FakeConnection())
    output = tmp_path / "health.json"
    output.write_text('{"status":"healthy","check_id":"old"}')
    code = pg_health.main(["--config", "config.json", "--output", str(output), "--check-id", "new"])
    assert code == 0
    assert json.loads(output.read_text())["check_id"] == "new"
    assert json.loads(capsys.readouterr().out)["check_id"] == "new"
    assert list(tmp_path.glob("*.tmp")) == []


def test_cli_reports_output_error_without_leaking_exception(configured, monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(pg_health.psycopg, "connect", lambda *args, **kwargs: FakeConnection())
    code = pg_health.main(["--config", "config.json", "--output", str(tmp_path / "missing" / "health.json")])
    assert code == 2
    result = json.loads(capsys.readouterr().out)
    assert result["diagnostic_error_type"] == "FileNotFoundError"
    assert "never-print-this" not in json.dumps(result)
