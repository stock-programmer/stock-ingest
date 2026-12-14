"""QFQ deployment changes durable scope; display never borrows raw completion."""
from dataclasses import replace
from datetime import date
import io
import json
import sys
from types import SimpleNamespace

import pytest

from stock_ingest import monitor
from stock_ingest.config import Config
from stock_ingest.runtime import configured_qfq_policy, read_events
from test_daily_daemon import Clock, daily, job, write_json
from test_monitor_overall import NOW, workspace, reader
from test_monitor_page import render_snapshots, snapshot as page_snapshot
from test_optional_market_daemon import make_daemon, write_job, check, BJ, SH, END


BASES = ["unadjusted", "qfq"]


@pytest.fixture
def config(tmp_path):
    return Config(tmp_path, date(2026, 6, 1), "postgresql://invalid-do-not-connect/test",
                  tmp_path / "data", qfq_enabled=True)


def test_enable_qfq_invalidates_old_same_day_raw_completion(config):
    clock, launches = Clock(), []
    raw = replace(config, qfq_enabled=False)
    job(raw, clock)
    old = daily(raw, clock, launches)
    assert old.tick() and old.state["status"] == "idle"
    upgraded = daily(config, clock, launches)
    assert upgraded.state["price_basis_refresh_required"]
    assert upgraded.tick()
    assert len(launches) == 1
    assert upgraded.state["retry_symbols"] is None
    assert upgraded.state["finished_end_date"] is None
    pointer = json.loads((config.data_dir / "current-collection.json").read_text())
    assert pointer["price_bases"] == BASES
    assert pointer["symbols"] is None
    assert pointer["scope_retry_count"] == 0


def test_old_raw_job_without_daemon_state_cannot_certify_qfq(config):
    clock, launches = Clock(), []
    job(config, clock)
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert len(launches) == 1
    assert daemon.state["price_bases"] == BASES


def test_adopt_live_raw_worker_then_launch_full_dual_basis(config):
    clock, launches = Clock(), []
    directory, state = job(config, clock, status="running")
    write_json(config.data_dir / "daemon-state.json", {
        "status": "watching", "end_date": "2026-09-30", "job_dir": str(directory),
        "retry_symbols": [SH], "scope_retry_count": 2, "next_restart_at": "2026-10-01T11:00:00Z",
    })
    daemon = daily(config, clock, launches, alive=True)
    assert daemon.tick()
    assert daemon.state["last_reason"] == "collector_alive"
    assert not launches
    daemon.probe = lambda *_: False
    state.update(status="completed", exit_code=0,
                 result={"event": "run_finished", "status": "completed"})
    write_json(directory / "status.json", state)
    assert daemon.tick()
    assert len(launches) == 1
    assert daemon.state["retry_symbols"] is None
    assert daemon.state["scope_retry_count"] == 0


def test_pending_basis_migration_survives_daemon_restart(config):
    clock, launches = Clock(), []
    directory, state = job(config, clock, status="running")
    write_json(config.data_dir / "daemon-state.json", {
        "status": "idle", "end_date": "2026-09-30", "finished_end_date": "2026-09-30",
    })
    first = daily(config, clock, launches, alive=True)
    assert first.tick() and not launches
    saved = json.loads((config.data_dir / "daemon-state.json").read_text())
    assert saved["price_bases"] == BASES
    assert saved["price_basis_refresh_required"]
    assert saved["policy_refresh_required"]
    state.update(status="completed", exit_code=0,
                 result={"event": "run_finished", "status": "completed"})
    write_json(directory / "status.json", state)
    resumed = daily(config, clock, launches)
    assert resumed.tick()
    assert len(launches) == 1
    assert resumed.state["retry_symbols"] is None


def test_dual_basis_holiday_requested_end_is_durable(config):
    clock, launches = Clock("2026-10-04T21:00:00+08:00"), []
    directory, state = job(config, clock, end="2026-10-04")
    state["result"]["price_bases"] = BASES
    state["result"]["qfq_policy"] = configured_qfq_policy(config)
    write_json(directory / "status.json", state)
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["finished_end_date"] == "2026-10-04"
    assert daemon.state["status"] == "idle"
    assert not launches
    clock.set("2026-10-05T19:59:59+08:00")
    resumed = daily(config, clock, launches)
    assert resumed.tick() and not launches
    clock.set("2026-10-05T20:00:00+08:00")
    assert resumed.tick()
    assert launches[0][1] == date(2026, 10, 5)


def test_dual_basis_empty_calendar_scope_does_not_loop_migration(config):
    clock, launches = Clock(), []
    directory, state = job(config, clock, status="running")
    state.update(status="completed", exit_code=0)
    write_json(directory / "status.json", state)
    (directory / "progress.jsonl").write_text(json.dumps({
        "event": "no_trading_sessions", "price_bases": BASES, "qfq_policy": configured_qfq_policy(config),
        "start": "2026-06-01", "end": "2026-09-30",
    }) + "\n", encoding="utf-8")
    daemon = daily(config, clock, launches)
    assert daemon.tick() and daemon.state["status"] == "idle"
    assert daemon.state["last_reason"] == "no_trading_sessions"
    assert daemon.tick() and not launches


@pytest.mark.parametrize("terminal", ["blocked", "stopped"])
def test_qfq_enable_preserves_operator_terminal_state(config, terminal):
    write_json(config.data_dir / "daemon-state.json", {
        "status": terminal, "end_date": "2026-09-30", "price_bases": ["unadjusted"],
    })
    launches = []
    daemon = daily(config, Clock(), launches)
    assert daemon.tick() is False
    assert not launches
    assert daemon.state["status"] == terminal


def test_basis_migration_does_not_bypass_global_source_stop(config):
    clock, launches = Clock(), []
    directory, state = job(config, clock, status="incomplete", reason="source_access_denied")
    write_json(directory / "status.json", state)
    daemon = daily(config, clock, launches)
    assert daemon.tick() is False
    assert daemon.state["status"] == "blocked"
    assert not launches


def test_qfq_retry_stays_per_stock_and_excludes_optional_market(tmp_path):
    daemon = make_daemon(tmp_path)
    daemon.config = replace(daemon.config, qfq_enabled=True)
    daemon.state["price_bases"] = BASES
    daemon.state["qfq_policy"] = configured_qfq_policy(daemon.config)
    result = {"status": "incomplete", "price_bases": BASES,
              "qfq_policy": configured_qfq_policy(daemon.config), "restartable": True,
              "stop_reason": "recoverable_source_failure", "processed": 2, "skipped": 0,
              "unprocessed": 0, "errors": 1, "validation_errors": 2, "deferred_errors": 1,
              "retry_symbols": [BJ, SH], "review_symbols": [], "industry_pending": {},
              "qfq": {"errors": 1, "pending_symbols": [BJ, SH]}}
    directory, state, pointer = write_job(daemon, result,
        checks=[check(BJ, 0, deferred=True, qfq={"errors": 1}), check(SH, 1, qfq={"errors": 1})])
    daemon.handle_finished_job(directory, state, END, pointer)
    assert daemon.state["status"] == "backoff"
    assert daemon.state["retry_symbols"] == [SH]
    assert not daemon.state["scope_has_review"]
    result.update(processed=1, validation_errors=1, deferred_errors=0, retry_symbols=[SH])
    directory, state, pointer = write_job(daemon, result,
        checks=[check(SH, 1, qfq={"errors": 1})], symbols=[SH], subset=True)
    daemon.handle_finished_job(directory, state, END, pointer)
    assert daemon.state["last_reason"] == "recoverable_source_failure"
    assert daemon.state["status"] == "cooldown"
    assert daemon.state["retry_symbols"] == [SH]


def test_runtime_keeps_one_security_traversal_and_price_basis_metadata():
    events = [
        {"event": "run_started", "run_id": "test-run", "symbols": 1, "price_bases": BASES},
        {"event": "security_checked", "symbol": SH, "position": 1, "total": 1,
         "verified": 10, "qfq": {"status": "VERIFIED", "verified_rows": 10}},
        {"event": "run_finished", "processed": 1, "price_bases": BASES,
         "qfq": {"processed": 1, "verified_rows": 10}},
    ]
    state = {}
    assert read_events(io.BytesIO("".join(json.dumps(e) + "\n" for e in events).encode()), state)
    assert state["price_bases"] == BASES
    assert state["total_symbols"] == 1
    assert state["result"]["processed"] == 1
    assert state["last_progress"]["position"] == 1


def qfq_workspace(tmp_path, monkeypatch, *, fail=False):
    root = workspace(tmp_path)
    path = root / "config.json"
    settings = json.loads(path.read_text())
    settings.update(qfq_enabled=True, optional_markets=["bj"])
    write_json(path, settings)
    counts = {"symbols_total": 2, "complete_symbols": 0, "pending_symbols": [SH, BJ],
              "visited_count": 1, "visited_symbols": [SH], "verified_rows": 0,
              "expected_sessions": 10, "checked_sessions": 5}

    def qfq_progress(db, symbols, floor, end):
        assert symbols == [SH, BJ]
        assert str(end) == "2026-09-30"
        if fail:
            raise RuntimeError("private-dsn")
        return counts

    monkeypatch.setitem(sys.modules, "stock_ingest.qfq", SimpleNamespace(qfq_progress=qfq_progress))
    raw = {"total": 2, "visited": 2, "verified": 2, "pending": 0,
           "optional_markets": ["bj"], "required_total": 1, "required_verified": 1,
           "required_pending": 0, "optional_total": 1, "optional_verified": 1, "optional_pending": 0}
    db = SimpleNamespace(monitor_progress=lambda *args, **kwargs: raw,
                         monitor_symbols=lambda: [SH, BJ])
    return root, lambda _: db


def test_monitor_separates_complete_raw_from_pending_qfq(tmp_path, monkeypatch):
    root, factory = qfq_workspace(tmp_path, monkeypatch)
    snapshot = monitor.read_snapshot(root, now=NOW, database_factory=factory, cache_seconds=0)
    overall = snapshot["overall"]
    assert overall["percent"] == 100
    assert overall["price_bases"] == BASES
    assert overall["qfq"]["percent"] == 0
    assert overall["qfq"]["pending"] == 2
    assert overall["qfq"]["required_pending"] == 1
    assert overall["qfq"]["optional_pending"] == 1
    assert snapshot["progress"]["processed"] == 1
    assert any("旧的不复权任务" in text for text in snapshot["notices"])


def test_monitor_qfq_failure_does_not_invent_raw_based_completion(tmp_path, monkeypatch):
    root, factory = qfq_workspace(tmp_path, monkeypatch, fail=True)
    snapshot = monitor.read_snapshot(root, now=NOW, database_factory=factory, cache_seconds=0)
    assert snapshot["overall"]["available"]
    assert snapshot["overall"]["qfq"]["available"] is False
    assert snapshot["overall"]["qfq"]["percent"] is None
    assert "private-dsn" not in json.dumps(snapshot)
    assert any("前复权覆盖统计暂不可用" in text for text in snapshot["notices"])


def test_monitor_cache_invalidates_when_qfq_enabled(tmp_path, monkeypatch):
    root = workspace(tmp_path)
    factory, calls = reader()
    before = monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert "qfq" not in before["overall"]
    path = root / "config.json"
    settings = json.loads(path.read_text())
    settings["qfq_enabled"] = True
    write_json(path, settings)
    after = monitor.read_snapshot(root, now=NOW, database_factory=factory)
    assert len(calls) == 2
    assert after["overall"]["qfq"]["available"] is False


def test_dashboard_raw_completion_cannot_mask_qfq_pending():
    data = page_snapshot(state="completed", selection="all")
    data["overall"].update(price_bases=BASES, percent=100,
        qfq={"available": True, "total": 1000, "verified": 200, "pending": 800,
             "percent": 20, "required_pending": 800, "verified_rows": 50})
    nodes, = render_snapshots(data)
    assert nodes["overall-heading"]["textContent"] == "原始行情累计遍历进度"
    assert nodes["qfq-panel"]["hidden"] is False
    assert nodes["qfq-percent"]["textContent"] == "20.0%"
    assert nodes["qfq-pending"]["textContent"] == "800"
    assert nodes["state-label"]["textContent"] == "本轮已结束 · 前复权待补"


def test_dashboard_unavailable_qfq_clears_previous_coverage():
    data = page_snapshot()
    data["overall"].update(price_bases=BASES, qfq={"available": True, "total": 1000,
        "verified": 200, "pending": 800, "percent": 20, "verified_rows": 50})
    missing = page_snapshot(state="completed")
    missing["overall"].update(price_bases=BASES, qfq={"available": False, "error": "前复权尚未部署"})
    _, nodes = render_snapshots(data, missing)
    for field in ("qfq-percent", "qfq-verified", "qfq-total", "qfq-pending", "qfq-rows"):
        assert nodes[field]["textContent"] == "—"
    assert nodes["qfq-progress-fill"]["style"]["width"] == "0%"
    assert "aria-valuenow" not in nodes["qfq-progress"]["attributes"]
    assert nodes["state-label"]["textContent"] == "本轮已结束 · 前复权待补"


@pytest.mark.parametrize("failure", ["timeout", "invalid_counts"])
def test_raw_statistics_failure_does_not_hide_qfq_coverage(tmp_path, monkeypatch, failure):
    from psycopg.errors import QueryCanceled

    root, factory = qfq_workspace(tmp_path, monkeypatch)
    db = factory(None)
    healthy = db.monitor_progress

    def broken(*args, **kwargs):
        if failure == "timeout":
            raise QueryCanceled("private-dsn")
        return {"total": -1}

    db.monitor_progress = broken
    result = monitor.read_snapshot(root, now=NOW, database_factory=factory, cache_seconds=0)
    overall = result["overall"]
    assert overall["available"] is False
    assert overall["percent"] is None
    assert overall["qfq"]["available"] is True
    assert overall["qfq"]["total"] == 2
    assert overall["qfq"]["visited"] == 1
    assert overall["qfq"]["pending"] == 2
    assert "private-dsn" not in json.dumps(result)
    assert not any("日期范围尚未确定" in notice for notice in result["notices"])
    if failure == "timeout":
        assert "查询超时" in overall["error"]
    db.monitor_progress = healthy
    recovered = monitor.read_snapshot(root, now=NOW, database_factory=factory, cache_seconds=0)
    assert recovered["overall"]["available"] is True
    assert recovered["overall"]["qfq"]["available"] is True


def test_monitor_database_initialization_failure_has_accurate_qfq_error(tmp_path, monkeypatch):
    root, _ = qfq_workspace(tmp_path, monkeypatch)

    def broken_factory(dsn):
        raise RuntimeError("private-dsn")

    result = monitor.read_snapshot(root, now=NOW, database_factory=broken_factory, cache_seconds=0)
    assert result["overall"]["available"] is False
    assert result["overall"]["qfq"]["available"] is False
    assert "数据库读取失败" in result["overall"]["qfq"]["error"]
    assert not any("日期范围尚未确定" in notice for notice in result["notices"])
    assert "private-dsn" not in json.dumps(result)


def test_dashboard_keeps_qfq_visible_when_raw_statistics_fail():
    data = page_snapshot()
    data["overall"].update(available=False, percent=None, price_bases=BASES,
        error="累计统计暂不可用：数据库查询超时", qfq={"available": True, "total": 1000,
        "verified": 200, "pending": 800, "percent": 20, "verified_rows": 17200})
    nodes = render_snapshots(data)[0]
    assert nodes["position"]["textContent"] == "—"
    assert nodes["qfq-panel"]["hidden"] is False
    assert nodes["qfq-percent"]["textContent"] == "20.0%"
    assert nodes["qfq-verified"]["textContent"] == "200"


def test_statistics_retain_scoped_last_success_without_marking_refresh_available(tmp_path, monkeypatch):
    from datetime import timedelta
    from unittest.mock import patch
    from psycopg.errors import QueryCanceled

    root, factory = qfq_workspace(tmp_path, monkeypatch)
    db = factory(None)
    raw_reader, symbols_reader = db.monitor_progress, db.monitor_symbols
    clock = [100.0]
    monkeypatch.setattr(monitor.time, "monotonic", lambda: clock[0])
    good = monitor.read_snapshot(root, now=NOW, database_factory=factory)["overall"]
    original_qfq_time = good["qfq"]["observed_at"]

    def broken(*args, **kwargs):
        raise QueryCanceled("private-dsn")
    db.monitor_progress = db.monitor_symbols = broken
    for minute in (1, 2):
        clock[0] += 31  # Expire the default 30-second database-statistics cache.
        bad = monitor.read_snapshot(root, now=NOW + timedelta(minutes=minute),
                                    database_factory=factory)["overall"]
        assert bad["available"] is False
        assert bad["percent"] is None
        assert bad["last_success"]["observed_at"] == good["observed_at"]
        assert bad["last_success"]["visited"] == 2
        assert "qfq" not in bad["last_success"]
        assert "last_success" not in bad["last_success"]
        qfq = bad["qfq"]
        assert qfq["available"] is False
        assert qfq["percent"] is None
        assert qfq["last_success"]["observed_at"] == original_qfq_time
        assert qfq["last_success"]["visited"] == 1
        assert "last_success" not in qfq["last_success"]
        assert "private-dsn" not in json.dumps(bad)

    db.monitor_progress, db.monitor_symbols = raw_reader, symbols_reader
    clock[0] += 31  # Expire the default 30-second database-statistics cache.
    recovered = monitor.read_snapshot(root, now=NOW + timedelta(minutes=3),
                                      database_factory=factory)["overall"]
    assert recovered["available"] and recovered["qfq"]["available"]
    assert "last_success" not in recovered and "last_success" not in recovered["qfq"]
    assert "error" not in recovered and "error" not in recovered["qfq"]

    db.monitor_progress = db.monitor_symbols = broken
    changed_scope = monitor._read_overall(root, {"date_range": {"end": "2026-10-02"}}, {},
                                         NOW, database_factory=factory)
    assert "last_success" not in changed_scope
    assert "last_success" not in changed_scope["qfq"]


def test_dashboard_labels_historical_counts_without_certifying_current_completion():
    data = page_snapshot(state="completed")
    old = dict(data["overall"])
    data["overall"].update(available=False, percent=None, price_bases=BASES,
        error="数据库查询超时", last_success=old,
        qfq={"available": False, "error": "数据库连接超时", "last_success": {
            "available": True, "total": 1000, "verified": 1000, "pending": 0,
            "required_pending": 0, "percent": 100, "verified_rows": 86000,
            "observed_at": "2026-10-02T00:00:00Z"}})
    nodes = render_snapshots(data)[0]
    assert nodes["position"]["textContent"] == "1,000"
    assert nodes["qfq-percent"]["textContent"] == "100.0%"
    for field in ("overall-status", "qfq-status"):
        assert "上次成功数据" in nodes[field]["textContent"]
        assert "本次刷新失败" in nodes[field]["textContent"]
        assert nodes[field]["dataset"]["tone"] == "warn"
    assert "前复权待补" in nodes["state-label"]["textContent"]
    assert nodes["state"]["dataset"]["tone"] == "warn"
