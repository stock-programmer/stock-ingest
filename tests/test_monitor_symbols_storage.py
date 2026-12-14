"""Monitoring symbol reads stay bounded without accessing a real database."""

from types import SimpleNamespace
from unittest.mock import patch

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from stock_ingest.storage import Database


class Connection:
    def __init__(self, rows=(), error=None):
        self.rows = rows
        self.error = error
        self.commands = []
        self.exit_error = None
        self.closed = False

    def transaction(self):
        return self

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, error_type, error, traceback):
        self.exit_error = error_type

    def execute(self, statement):
        command = statement.as_string() if isinstance(statement, sql.Composable) else statement
        self.commands.append(" ".join(command.split()))
        if command.startswith("SELECT") and self.error is not None:
            raise self.error
        return SimpleNamespace(fetchall=lambda: list(self.rows))


@pytest.mark.parametrize("symbols", [[], ["sh.600000", "sz.000001"]])
def test_monitor_symbols_reads_only_codes_after_applying_read_only_limits(symbols):
    connection = Connection([{"symbol": symbol} for symbol in symbols])
    with patch("stock_ingest.storage.psycopg.connect", return_value=connection) as connect:
        result = Database("unused-test-dsn", schema='quoted"schema').monitor_symbols()

    assert result == symbols
    connect.assert_called_once_with("unused-test-dsn", row_factory=dict_row, connect_timeout=3, autocommit=True)
    assert connection.commands == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
        "SET LOCAL statement_timeout = '10000ms'",
        'SET LOCAL search_path TO "quoted""schema"',
        "SELECT symbol FROM security WHERE status = 'listed' ORDER BY symbol",
    ]
    assert connection.exit_error is None


def test_monitor_symbols_releases_connection_and_propagates_sql_timeout():
    connection = Connection(error=psycopg.errors.QueryCanceled("synthetic SQL timeout"))
    with patch("stock_ingest.storage.psycopg.connect", return_value=connection):
        with pytest.raises(psycopg.errors.QueryCanceled):
            Database("unused-test-dsn").monitor_symbols()

    assert connection.exit_error is psycopg.errors.QueryCanceled
