"""Optional-market accounting never changes the underlying verification facts."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

from stock_ingest.storage import Database


START = date(2026, 6, 1)
END = date(2026, 9, 30)


def checkpoint(symbol, start=START, end=END, status="PENDING"):
    return {"symbol": symbol, "start_date": start, "end_date": end, "status": status}


class PendingDatabase(Database):
    def __init__(self, rows):
        super().__init__("never-connect")
        self.rows, self.commands = rows, []

    @contextmanager
    def _connection(self):
        yield self

    def execute(self, statement, params=None):
        statement = " ".join(statement.split())
        self.commands.append((statement, params))
        if statement.startswith("SET"):
            return SimpleNamespace(fetchall=lambda: [])
        assert "status = 'PENDING'" in statement
        assert "start_date <= %s AND end_date >= %s" in statement
        symbols, start, end = params
        rows = [{"symbol": row["symbol"]} for row in self.rows if row["symbol"] in symbols
                and row["status"] == "PENDING" and row["start_date"] <= start and row["end_date"] >= end]
        return SimpleNamespace(fetchall=lambda: rows)


def test_only_pending_checkpoint_covering_the_complete_request_can_authorize_skip():
    rows = [checkpoint("bj.920001"), checkpoint("bj.920001"),
            checkpoint("bj.920002", end=date(2026, 9, 29)),
            checkpoint("bj.920003", start=date(2026, 6, 2)),
            checkpoint("bj.920004", status="VERIFIED")]
    db = PendingDatabase(rows)
    assert db.pending_checkpoint_symbols(
        ["bj.920003", "bj.920001", "bj.920002", "bj.920004", "bj.920005", "bj.920001"], START, END
    ) == ["bj.920001"]
    assert db.commands[0] == ("SET TRANSACTION READ ONLY", None)
    assert db.commands[1][1][1:] == (START, END)


def test_old_pending_range_cannot_skip_a_new_end_date_and_unvisited_cannot_skip():
    db = PendingDatabase([checkpoint("bj.920001")])
    assert db.pending_checkpoint_symbols(["bj.920001", "bj.920002"], START, date(2026, 10, 9)) == []
    assert db.pending_checkpoint_symbols(["bj.920002"], START, END) == []
    assert db.pending_checkpoint_symbols([], START, END) == []


def test_required_and_optional_counts_share_real_coverage_without_promoting_pending():
    symbols = ["bj.920001", "bj.920002", "sh.600000", "sz.000001"]
    rows = [checkpoint("bj.920001"), checkpoint("sh.600000", status="VERIFIED"),
            checkpoint("sz.000001", status="VERIFIED")]
    original = deepcopy(rows)
    commands = []

    class Connection:
        closed = False
        def transaction(self): return self
        def close(self): self.closed = True
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, statement, params=None):
            statement = str(statement)
            commands.append(statement)
            result = ([{"symbol": symbol} for symbol in symbols] if "SELECT symbol FROM security" in statement
                      else rows if "FROM task_checkpoint" in statement else [])
            return SimpleNamespace(fetchall=lambda: result)

    with patch("stock_ingest.storage.psycopg.connect", return_value=Connection()):
        db = Database("never-connect")
        optional = db.monitor_progress(START, END, optional_markets=["bj"])
        restored = db.monitor_progress(START, END, optional_markets=[])
    assert optional == {
        "total": 4, "visited": 3, "verified": 2, "pending": 2, "optional_markets": ["bj"],
        "required_total": 2, "required_verified": 2, "required_pending": 0,
        "optional_total": 2, "optional_verified": 0, "optional_pending": 2,
    }
    assert restored == {"total": 4, "visited": 3, "verified": 2, "pending": 2}
    assert rows == original
    assert all("INSERT" not in command and "UPDATE" not in command and "DELETE" not in command for command in commands)
    assert sum("REPEATABLE READ READ ONLY" in command for command in commands) == 2
