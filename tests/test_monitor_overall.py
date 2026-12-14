"""Cumulative progress is based on checkpoint coverage, never a subset's finish."""
from __future__ import annotations

from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from stock_ingest import monitor
from stock_ingest.storage import Database, _continuous_starts


NOW = datetime(2026, 10, 2, 3, 0, tzinfo=timezone.utc)
FLOOR = date(2021, 1, 1)
END = date(2026, 9, 30)


@pytest.fixture(autouse=True)
def clear_cache():
    monitor._overall_cache.clear()
    yield
    monitor._overall_cache.clear()


def workspace(tmp_path, *, position=1, total=2, end=END, completed=False,
              selection="subset", skipped=False, starting=False):
    root = tmp_path
    (root / "config.json").write_text(json.dumps({
        "start_date": str(FLOOR), "database_dsn": "unused-test-dsn", "data_dir": "data",
    }), encoding="utf-8")
    job = root / "data" / "runs" / "current"
    job.mkdir(parents=True, exist_ok=True)
    pointer = {"job_dir": str(job), "end_date": "2026-10-01"}
    (root / "data" / "current-collection.json").write_text(json.dumps(pointer), encoding="utf-8")
    events = [] if starting else [
        {"event": "run_started", "symbols": total, "selection": selection,
         "start": str(FLOOR), "end": str(end)},
        {"event": "security_skipped" if skipped else "security_checked", "symbol": "sh.600000",
         "position": position, "total": total, "verified": 50, "errors": 0},
    ]
    if completed:
        events.append({"event": "run_finished", "status": "completed",
                       "processed": 0 if skipped else total, "skipped": total if skipped else 0,
                       "errors": 0})
    state = {"status": "starting" if starting else "completed" if completed else "running",
             "started_at": (NOW - timedelta(hours=1)).isoformat(), "updated_at": NOW.isoformat(),
             "collector_pid": 101, "supervisor_pid": 102, "total_symbols": total}
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    (job / "progress.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    return root


def reader(counts=None):
    calls = []
    counts = counts or {"total": 10, "visited": 10, "verified": 8, "pending": 2}

    def factory(dsn):
        assert dsn == "unused-test-dsn"

        def progress(floor, end):
            calls.append((floor, end))
            return dict(counts)
        return SimpleNamespace(monitor_progress=progress)
    return factory, calls


def test_new_subset_round_never_resets_cumulative_full_traversal(tmp_path):
    root = workspace(tmp_path)
    factory, calls = reader()
    snapshot = monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=factory)
    assert snapshot["progress"]["percent"] == 50
    assert snapshot["overall"] == {
        "available": True, "start": str(FLOOR), "end": str(END), "total": 10,
        "visited": 10, "percent": 100, "verified": 8, "pending": 2, "observed_at": NOW.isoformat(),
    }
    assert snapshot["selection"] == "subset"
    assert calls == [(FLOOR, END)]


def test_completed_subset_does_not_make_global_quality_complete(tmp_path):
    factory, _ = reader()
    snapshot = monitor.read_snapshot(workspace(tmp_path, completed=True), now=NOW,
                                     process_probe=lambda *_: False, database_factory=factory)
    assert snapshot["state"] == "completed"
    assert snapshot["overall"]["pending"] == 2
    assert snapshot["overall"]["verified"] == 8
    assert snapshot["selection"] == "subset"


def test_skipped_event_advances_live_round_even_without_checked_events(tmp_path):
    factory, _ = reader()
    snapshot = monitor.read_snapshot(workspace(tmp_path, total=5, position=5, skipped=True), now=NOW,
                                     process_probe=lambda *_: True, database_factory=factory)
    assert snapshot["progress"]["percent"] == 100
    assert snapshot["progress"]["processed"] == 0
    assert snapshot["progress"]["skipped"] == 5
    assert snapshot["progress"]["last_symbol"] is None


def test_missing_scope_cannot_guess_holiday_end_as_a_trading_day(tmp_path):
    factory, calls = reader()
    snapshot = monitor.read_snapshot(workspace(tmp_path, starting=True), now=NOW,
                                     process_probe=lambda *_: True, database_factory=factory)
    assert snapshot["overall"]["available"] is False
    assert snapshot["overall"]["percent"] is None
    assert calls == []


def test_starting_round_reuses_valid_calendar_scope_without_losing_cumulative_progress(tmp_path):
    root = workspace(tmp_path, starting=True)
    (root / "data" / "calendar.json").write_text(json.dumps({
        "start": str(FLOOR), "end": "2026-10-01", "trading_dates": [str(END)], "raw_ids": ["calendar-proof"],
    }), encoding="utf-8")
    factory, calls = reader()
    snapshot = monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=factory)
    assert snapshot["overall"]["available"] is True
    assert snapshot["overall"]["percent"] == 100
    assert snapshot["overall"]["end"] == str(END)
    assert calls == [(FLOOR, END)]


def test_cumulative_cache_throttles_queries_and_scope_change_invalidates(tmp_path):
    root = workspace(tmp_path)
    factory, calls = reader()
    with patch.object(monitor.time, "monotonic", return_value=100):
        monitor.read_snapshot(root, now=NOW, database_factory=factory)
        monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert len(calls) == 1
    workspace(root, end=date(2026, 10, 2))
    with patch.object(monitor.time, "monotonic", return_value=101):
        changed = monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert len(calls) == 2
    assert changed["overall"]["end"] == "2026-10-02"


def test_database_failure_after_cached_success_is_explicitly_unavailable(tmp_path):
    root = workspace(tmp_path)
    good, _ = reader()
    fail = False

    def factory(dsn):
        if fail:
            raise RuntimeError("secret connection information")
        return good(dsn)

    with patch.object(monitor.time, "monotonic", return_value=100):
        assert monitor.read_snapshot(root, now=NOW, database_factory=factory)["overall"]["percent"] == 100
    fail = True
    with patch.object(monitor.time, "monotonic", return_value=131):
        broken = monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert broken["overall"]["available"] is False
    assert broken["overall"]["percent"] is None
    assert broken["overall"]["visited"] is None
    assert "secret" not in json.dumps(broken)
    assert any("累计统计暂不可用" in notice for notice in broken["notices"])


def test_overall_default_cache_lasts_thirty_seconds_and_explicit_override_is_preserved(tmp_path):
    root = workspace(tmp_path)
    factory, calls = reader()
    for instant in (100, 111, 129):
        with patch.object(monitor.time, "monotonic", return_value=instant):
            monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert len(calls) == 1
    with patch.object(monitor.time, "monotonic", return_value=131):
        monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert len(calls) == 2
    with patch.object(monitor.time, "monotonic", return_value=137):
        monitor.read_snapshot(root, now=NOW, database_factory=factory, cache_seconds=5)
    assert len(calls) == 3


@pytest.mark.parametrize("fail", [False, True])
def test_overall_closes_its_database_after_success_or_failed_read(tmp_path, fail):
    root = workspace(tmp_path)
    closed = []
    factory, _ = reader()

    def database(dsn):
        db = factory(dsn)
        db.close = lambda: closed.append(True)
        if fail:
            def broken(*_):
                raise RuntimeError("read failed")
            db.monitor_progress = broken
        return db

    snapshot = monitor.read_snapshot(root, now=NOW, database_factory=database)
    assert snapshot["overall"]["available"] is not fail
    assert closed == [True]
    monitor.read_snapshot(root, now=NOW, database_factory=database)
    assert closed == [True], "A cached result must not create or close another database."


def test_old_subset_command_is_recognized_without_new_events(tmp_path):
    root = workspace(tmp_path, selection=None)
    path = root / "data" / "runs" / "current" / "status.json"
    state = json.loads(path.read_text(encoding="utf-8"))
    state["command"] = ["python", "collect", "--symbols", "sh.600000"]
    path.write_text(json.dumps(state), encoding="utf-8")
    factory, _ = reader()
    assert monitor.read_snapshot(root, now=NOW, database_factory=factory)["selection"] == "subset"


def checkpoint(symbol, start, end, status="VERIFIED"):
    return {"symbol": symbol, "start_date": date(2026, 6, start),
            "end_date": date(2026, 6, end), "status": status}


def test_shared_verified_prefix_preserves_gaps_and_pending_overlap():
    rows = [checkpoint("a", 1, 3), checkpoint("a", 5, 10),
            checkpoint("b", 1, 10), checkpoint("b", 4, 5, "PENDING")]
    assert _continuous_starts(["a", "b", "c"], date(2026, 6, 1), rows) == {
        "a": date(2026, 6, 4), "b": date(2026, 6, 4), "c": date(2026, 6, 1),
    }


def test_database_monitor_uses_read_only_snapshot_and_complete_window_coverage():
    rows = [checkpoint("a", 1, 10), checkpoint("b", 1, 10, "PENDING"),
            checkpoint("c", 1, 1), checkpoint("d", 1, 3), checkpoint("d", 5, 10),
            checkpoint("e", 1, 10), checkpoint("e", 4, 5, "PENDING"),
            checkpoint("f", 1, 3), checkpoint("f", 4, 10, "PENDING")]
    commands = []

    class Connection:
        closed = False
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def transaction(self): return nullcontext()
        def close(self): self.closed = True
        def execute(self, statement, params=None):
            text = str(statement)
            commands.append(text)
            result = ([{"symbol": symbol} for symbol in "abcdefg"] if "SELECT symbol FROM security" in text
                      else rows if "FROM task_checkpoint" in text else [])
            return SimpleNamespace(fetchall=lambda: result)

    with patch("stock_ingest.storage.psycopg.connect", return_value=Connection()) as connect:
        counts = Database("unused-test-dsn").monitor_progress(date(2026, 6, 1), date(2026, 6, 10))
    assert counts == {"total": 7, "visited": 4, "verified": 1, "pending": 6}
    assert "READ ONLY" in commands[0]
    assert any("statement_timeout" in command for command in commands)
    assert connect.call_args.kwargs["connect_timeout"] == 3
    assert not any(word in " ".join(commands) for word in ("INSERT", "UPDATE", "DELETE"))
