"""Monitor policy, cached accounting and deferred rows, without DB/network calls."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from stock_ingest import monitor
from test_monitor_page import render_snapshots, snapshot as page_snapshot


NOW = datetime(2026, 10, 2, 6, 0, tzinfo=timezone.utc)
BASE = {"total": 4, "visited": 3, "verified": 2, "pending": 2}
OPTIONAL = {**BASE, "optional_markets": ["bj"],
            "required_total": 2, "required_verified": 2, "required_pending": 0,
            "optional_total": 2, "optional_verified": 0, "optional_pending": 2}


@pytest.fixture(autouse=True)
def clear_cache():
    monitor._overall_cache.clear()
    yield
    monitor._overall_cache.clear()


def workspace(tmp_path, events=None):
    config = {"start_date": "2026-06-01", "database_dsn": "never-connect", "optional_markets": ["bj"]}
    (tmp_path / "config.json").write_text(json.dumps(config), encoding="utf-8")
    job = tmp_path / "data" / "runs" / "optional"
    job.mkdir(parents=True)
    (tmp_path / "data" / "current-collection.json").write_text(
        json.dumps({"job_dir": str(job)}), encoding="utf-8")
    events = events or [{"event": "security_checked", "position": 1, "total": 4,
                         "symbol": "bj.920001", "errors": 3, "verified": 50}]
    events = [{"event": "run_started", "start": "2026-06-01", "end": "2026-09-30", "symbols": 4}, *events]
    (job / "progress.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    (job / "status.json").write_text(json.dumps({
        "status": "running", "started_at": NOW.isoformat(), "updated_at": NOW.isoformat(),
        "collector_pid": 1, "supervisor_pid": 2, "total_symbols": 4,
    }), encoding="utf-8")
    return tmp_path


def factory(calls):
    def create(dsn):
        assert dsn == "never-connect"
        def progress(start, end, optional_markets=()):
            calls.append(tuple(optional_markets))
            return dict(OPTIONAL if optional_markets else BASE)
        return SimpleNamespace(monitor_progress=progress)
    return create


def test_optional_policy_does_not_hide_global_pending_and_cache_changes_when_restored(tmp_path):
    root = workspace(tmp_path)
    calls = []
    make_db = factory(calls)
    with patch.object(monitor.time, "monotonic", return_value=100):
        optional = monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=make_db)
        monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=make_db)
        path = root / "config.json"
        config = json.loads(path.read_text(encoding="utf-8"))
        config["optional_markets"] = []
        path.write_text(json.dumps(config), encoding="utf-8")
        restored = monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=make_db)
    assert calls == [("bj",), ()]
    assert optional["overall"]["pending"] == restored["overall"]["pending"] == 2
    assert optional["overall"]["verified"] == restored["overall"]["verified"] == 2
    assert optional["overall"]["percent"] == restored["overall"]["percent"] == 75
    assert optional["overall"]["required_pending"] == 0
    assert "optional_markets" not in restored["overall"]


def test_deferred_checked_and_skipped_records_remain_visible_with_original_validation_errors(tmp_path):
    root = workspace(tmp_path, [
        {"event": "security_skipped", "position": 1, "total": 4, "symbol": "bj.920001",
         "reason": "optional_market_pending", "deferred": True},
        {"event": "security_checked", "position": 2, "total": 4, "symbol": "bj.920002",
         "errors": 0, "validation_errors": 3, "deferred": True, "verified": 50},
    ])
    snapshot = monitor.read_snapshot(root, now=NOW, process_probe=lambda *_: True, database_factory=factory([]))
    assert [row["symbol"] for row in snapshot["recent"]] == ["bj.920002", "bj.920001"]
    assert all(row["deferred"] for row in snapshot["recent"])
    assert snapshot["progress"]["deferred_symbols"] == ["bj.920001", "bj.920002"]
    assert snapshot["progress"]["deferred_errors"] == 3
    assert snapshot["progress"]["errors"] == 0
    assert snapshot["progress"]["validation_errors"] == 3
    assert snapshot["progress"]["symbols_with_errors"] == 1


def optional_page(**overrides):
    overall = {"available": True, "start": "2026-06-01", "end": "2026-09-30",
               "observed_at": NOW.isoformat(), "percent": 75, **OPTIONAL}
    return page_snapshot(overall=overall, **overrides)


def completed_daemon():
    return {
        "alive": True, "mode": "daily", "status": "idle", "last_scope_status": "completed",
        "job_dir": "same-job", "handled_job": "same-job", "finished_end_date": "2026-10-01",
        "required_market_result": {"optional_markets": ["bj"], "errors": 0, "error_count_confirmed": True},
    }


def test_page_uses_required_verification_counts_and_keeps_true_market_progress():
    nodes, = render_snapshots(optional_page())
    assert nodes["percent"]["textContent"] == "75.0%"
    assert nodes["overall-verified"]["textContent"] == "2"
    assert nodes["overall-pending"]["textContent"] == "0"
    assert nodes["overall-verified-label"]["textContent"] == "必需范围连续核验通过"
    assert nodes["overall-pending-label"]["textContent"] == "必需范围仍待核验通过"
    assert nodes["position"]["textContent"] == "3"
    assert nodes["total"]["textContent"] == "4"
    assert nodes["required-scope"]["textContent"] == "当前必需范围：沪深"
    assert "仍待核验 0 只" in nodes["required-counts"]["textContent"]
    assert "北交所" in nodes["optional-counts"]["textContent"]
    assert "北交所暂时跳过（保留待核验记录）：2 只" in nodes["optional-counts"]["textContent"]
    assert "暂时跳过（不影响本轮完成）" in nodes["optional-note"]["textContent"]
    assert "未标为核验通过" in nodes["optional-note"]["textContent"]


def test_old_incomplete_round_can_show_policy_completion_only_with_current_evidence():
    nodes, = render_snapshots(optional_page(state="incomplete", processes={"collector": False},
                                           job_dir="same-job", daemon=completed_daemon()))
    assert nodes["state-label"]["textContent"] == "必需范围已完成，北交所暂时跳过"
    assert nodes["overall-pending"]["textContent"] == "0"


@pytest.mark.parametrize("missing", ["required_pending", "confirmation", "same_job", "same_policy", "same_scope"])
def test_policy_alone_cannot_claim_shanghai_shenzhen_completed(missing):
    data = optional_page(state="incomplete", processes={"collector": False},
                         job_dir="same-job", daemon=completed_daemon())
    if missing == "required_pending": data["overall"]["required_pending"] = 1
    if missing == "confirmation": data["daemon"]["required_market_result"]["error_count_confirmed"] = False
    if missing == "same_job": data["job_dir"] = "another-job"
    if missing == "same_policy": data["daemon"]["required_market_result"]["optional_markets"] = []
    if missing == "same_scope": data["daemon"]["finished_end_date"] = "2026-09-29"
    nodes, = render_snapshots(data)
    assert nodes["state-label"]["textContent"] == "本轮已结束 · 待核验"


@pytest.mark.parametrize("optional_policy", [{}, {"optional_markets": []}])
def test_restoring_required_all_markets_restores_global_verification_counts(optional_policy):
    initial = optional_page()
    restored = optional_page()
    restored["overall"] = {"available": True, "percent": 75, **BASE, **optional_policy}
    _, nodes = render_snapshots(initial, restored)
    assert nodes["optional-policy"]["hidden"] is True
    assert nodes["overall-pending"]["textContent"] == "2"
    assert nodes["overall-verified"]["textContent"] == "2"
    assert nodes["overall-verified-label"]["textContent"] == "全范围连续核验通过"
    assert nodes["overall-pending-label"]["textContent"] == "全范围仍待核验通过"
    assert nodes["percent"]["textContent"] == "75.0%"


def test_deferred_pending_is_separate_from_required_cards_without_changing_traversal():
    data = optional_page()
    data["overall"].update(total=1054, visited=1054, percent=100, verified=1000, pending=54,
                           required_total=915, required_verified=900, required_pending=15,
                           optional_total=139, optional_verified=100, optional_pending=39)
    nodes, = render_snapshots(data)
    assert nodes["overall-verified"]["textContent"] == "900"
    assert nodes["overall-pending"]["textContent"] == "15"
    assert "北交所暂时跳过（保留待核验记录）：39 只" in nodes["optional-counts"]["textContent"]
    assert "连续核验通过 100 / 139 只" in nodes["optional-counts"]["textContent"]
    assert nodes["position"]["textContent"] == nodes["total"]["textContent"] == "1,054"
    assert nodes["percent"]["textContent"] == "100.0%"
    assert nodes["progress"]["attributes"]["aria-valuenow"] == "100"


@pytest.mark.parametrize("unavailable", [False, True])
def test_missing_required_counts_clear_previous_cards_without_using_global_counts(unavailable):
    data = optional_page()
    if unavailable:
        data["overall"]["available"] = False
    else:
        del data["overall"]["required_verified"]
        del data["overall"]["required_pending"]
    _, nodes = render_snapshots(optional_page(), data)
    assert nodes["overall-verified"]["textContent"] == "—"
    assert nodes["overall-pending"]["textContent"] == "—"
    assert nodes["overall-pending-label"]["textContent"] == "必需范围仍待核验通过"


def test_recent_deferred_rows_show_validation_errors_instead_of_zero_blocking_errors():
    nodes, = render_snapshots(optional_page(recent=[
        {"event": "security_checked", "symbol": "bj.920001", "errors": 0, "validation_errors": 3, "deferred": True},
        {"event": "security_skipped", "symbol": "bj.920002", "reason": "optional_market_pending", "deferred": True},
    ]))
    checked, skipped = nodes["recent-body"]["children"]
    assert checked["children"][5]["textContent"] == "3"
    assert checked["children"][-1]["textContent"] == "暂时跳过（不影响本轮完成）"
    assert skipped["children"][-1]["textContent"] == "暂时跳过（不影响本轮完成）"
