"""Read-only collection monitoring, exercised only against temporary job files."""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from stock_ingest.monitor import read_snapshot


NOW = datetime(2026, 10, 1, 13, 0, 0, tzinfo=timezone.utc)
STARTED = (NOW - timedelta(hours=1)).isoformat()


def checked(position=1, total=10, *, symbol=None, verified=20, errors=0, warnings=0):
    return {
        "event": "security_checked", "position": position, "total": total,
        "symbol": symbol or f"sh.{600000 + position:06d}",
        "start": "2026-06-01", "end": "2026-09-30",
        "expected": 22, "checked": 21, "verified": verified,
        "errors": errors, "warnings": warnings, "failure_details": [],
    }


@pytest.fixture
def job(tmp_path):
    def create(*, events=None, recorded="running", age=30, total=10, result=None,
               broken_tail=False, log_age=None):
        job_dir = tmp_path / "data" / "runs" / "test-job"
        job_dir.mkdir(parents=True)
        events = [checked(total=total)] if events is None else events
        status_file = job_dir / "status.json"
        log_file = job_dir / "progress.jsonl"
        state = {
            "status": recorded, "started_at": STARTED,
            "updated_at": (NOW - timedelta(seconds=age)).isoformat(),
            "supervisor_pid": 101, "collector_pid": 202,
            "run_id": "00000000-0000-4000-8000-000000000001",
            "total_symbols": total, "stdout": str(log_file),
            "stderr": str(job_dir / "stderr.log"),
        }
        checked_events = [event for event in events if event.get("event") == "security_checked"]
        if checked_events:
            state["last_progress"] = checked_events[-1]
        if events:
            state["last_event"] = events[-1]
        if result is not None:
            state["result"] = result
            state["finished_at"] = state["updated_at"]
        status_file.write_text(json.dumps(state), encoding="utf-8")
        log_file.write_text(
            "".join(json.dumps(event) + "\n" for event in events)
            + ('{"event":"security_check' if broken_tail else ""),
            encoding="utf-8",
        )
        modified = (NOW - timedelta(seconds=age if log_age is None else log_age)).timestamp()
        os.utime(log_file, (modified, modified))
        (tmp_path / "data" / "current-collection.json").write_text(
            json.dumps({"job_dir": str(job_dir), "status_file": str(status_file)}),
            encoding="utf-8",
        )
        return tmp_path
    return create


def alive(_pid, _started_at):
    return True


def absent(_pid, _started_at):
    return False


def test_recent_progress_and_matching_live_process_are_running(job):
    root = job()
    before = {str(path): path.read_bytes() for path in root.rglob("*") if path.is_file()}
    snapshot = read_snapshot(root, now=NOW, process_probe=alive)

    assert snapshot["state"] == "running"
    assert snapshot["recorded_status"] == "running"
    assert snapshot["processes"] == {"collector": True, "supervisor": True}
    assert snapshot["age_seconds"] == pytest.approx(30)
    assert snapshot["updated_at"] == (NOW - timedelta(seconds=30)).isoformat()
    assert snapshot["progress"]["last_symbol"] == "sh.600001"
    after = {str(path): path.read_bytes() for path in root.rglob("*") if path.is_file()}
    assert after == before, "Monitoring must not rewrite collector files."


def test_residual_running_record_with_absent_process_is_stopped(job):
    snapshot = read_snapshot(job(), now=NOW, process_probe=absent)
    assert snapshot["recorded_status"] == "running"
    assert snapshot["state"] == "stopped"
    assert snapshot["processes"]["collector"] is False


def test_live_process_with_old_event_is_stalled_without_claiming_it_exited(job):
    snapshot = read_snapshot(job(age=121), now=NOW, process_probe=alive, stale_after=120)
    assert snapshot["state"] == "stalled"
    assert snapshot["processes"]["collector"] is True
    assert snapshot["age_seconds"] == pytest.approx(121)


def test_unavailable_process_evidence_does_not_confirm_running(job):
    snapshot = read_snapshot(job(), now=NOW, process_probe=lambda _pid, _started: None)
    assert snapshot["state"] == "unknown"
    assert snapshot["processes"]["collector"] is None


@pytest.mark.parametrize("recorded", ["running", "supervisor_failed"])
def test_recent_log_and_live_collector_survive_failed_supervisor(job, recorded):
    root = job(recorded=recorded, age=600, log_age=5,
               events=[checked(1), checked(2)])
    snapshot = read_snapshot(
        root, now=NOW, process_probe=lambda pid, _: pid == 202,
    )

    assert snapshot["state"] == "running"
    assert snapshot["recorded_status"] == recorded
    assert snapshot["processes"] == {"collector": True, "supervisor": False}
    assert snapshot["updated_at"] == (NOW - timedelta(seconds=600)).isoformat()
    assert snapshot["status_age_seconds"] == pytest.approx(600)
    assert snapshot["log_updated_at"] == (NOW - timedelta(seconds=5)).isoformat()
    assert snapshot["age_seconds"] == pytest.approx(5)
    assert snapshot["progress"]["position"] == 2
    assert any("状态记录进程已退出" in notice for notice in snapshot["notices"])


def test_failed_supervisor_does_not_make_stale_live_collector_failed(job):
    snapshot = read_snapshot(
        job(recorded="supervisor_failed", age=5, log_age=600),
        now=NOW, process_probe=lambda pid, _: pid == 202,
    )
    assert snapshot["state"] == "stalled"
    assert snapshot["age_seconds"] == pytest.approx(600)
    assert snapshot["status_age_seconds"] == pytest.approx(5)


@pytest.mark.parametrize("collector_alive, expected", [(False, "failed"), (None, "unknown")])
def test_failed_supervisor_requires_collector_evidence(job, collector_alive, expected):
    snapshot = read_snapshot(
        job(recorded="supervisor_failed", log_age=5), now=NOW,
        process_probe=lambda pid, _: collector_alive if pid == 202 else False,
    )
    assert snapshot["state"] == expected
    assert any("状态记录器发生异常" in notice for notice in snapshot["notices"])


def test_terminal_log_result_takes_precedence_over_failed_supervisor(job):
    result = {"event": "run_finished", "status": "completed", "processed": 1,
              "skipped": 0, "verified_rows": 20, "errors": 0, "warnings": 0}
    snapshot = read_snapshot(
        job(recorded="supervisor_failed", events=[checked(1, total=1), result], total=1),
        now=NOW, process_probe=absent,
    )
    assert snapshot["state"] == "completed"
    assert snapshot["progress"]["position"] == 1


def test_status_write_failure_is_visible_without_marking_collector_failed(job):
    root = job()
    path = root / "data" / "runs" / "test-job" / "status.json"
    state = json.loads(path.read_text(encoding="utf-8"))
    state["status_write_failures"] = 4
    state["last_status_write_error"] = "PermissionError: access denied"
    path.write_text(json.dumps(state), encoding="utf-8")

    snapshot = read_snapshot(root, now=NOW, process_probe=alive)
    assert snapshot["state"] == "running"
    assert any("状态记录器曾写入失败" in notice for notice in snapshot["notices"])


def test_position_counts_traversed_symbols_separately_from_processed_and_errors(job):
    events = [
        checked(3, verified=20, errors=2, warnings=1),
        checked(7, verified=10, errors=4, warnings=2),
    ]
    progress = read_snapshot(job(events=events), now=NOW, process_probe=alive)["progress"]

    assert progress["position"] == 7
    assert progress["total"] == 10
    assert progress["percent"] == pytest.approx(70)
    assert progress["processed"] == 2
    assert progress["skipped"] == 5
    assert progress["verified_rows"] == 30
    assert progress["errors"] == 6
    assert progress["warnings"] == 3
    assert progress["symbols_with_errors"] == 2


def test_terminal_all_skipped_run_is_fully_traversed_with_zero_processed(job):
    result = {
        "event": "run_finished", "status": "completed", "processed": 0,
        "skipped": 5, "unprocessed": 0, "verified_rows": 0,
        "errors": 0, "warnings": 0, "industry_pending": {},
    }
    snapshot = read_snapshot(
        job(events=[result], recorded="completed", total=5, result=result),
        now=NOW, process_probe=absent,
    )
    assert snapshot["state"] == "completed"
    assert snapshot["progress"]["position"] == 5
    assert snapshot["progress"]["percent"] == pytest.approx(100)
    assert snapshot["progress"]["processed"] == 0
    assert snapshot["progress"]["skipped"] == 5


def test_full_traversal_with_errors_remains_incomplete(job):
    event = checked(1, total=1, errors=3)
    result = {
        "event": "run_finished", "status": "incomplete", "processed": 1,
        "skipped": 0, "unprocessed": 0, "verified_rows": event["verified"],
        "errors": 3, "warnings": 0, "industry_pending": {},
    }
    snapshot = read_snapshot(
        job(events=[event, result], recorded="incomplete", total=1, result=result),
        now=NOW, process_probe=absent,
    )
    assert snapshot["state"] == "incomplete"
    assert snapshot["progress"]["percent"] == pytest.approx(100)
    assert snapshot["progress"]["errors"] == 3


def test_terminal_result_precedes_runner_status_during_finalization(job):
    event = checked(1, total=1, errors=3)
    result = {
        "event": "run_finished", "status": "incomplete", "processed": 1,
        "skipped": 0, "unprocessed": 0, "verified_rows": event["verified"],
        "errors": 3, "warnings": 0,
    }
    snapshot = read_snapshot(
        job(events=[event, result], recorded="running", total=1, result=result),
        now=NOW, process_probe=absent,
    )
    assert snapshot["recorded_status"] == "running"
    assert snapshot["state"] == "incomplete"
    assert snapshot["progress"]["percent"] == pytest.approx(100)


def test_partially_written_log_tail_preserves_completed_events_and_reports_notice(job):
    snapshot = read_snapshot(job(broken_tail=True), now=NOW, process_probe=alive)
    assert snapshot["state"] == "running"
    assert snapshot["progress"]["processed"] == 1
    assert snapshot["progress"]["position"] == 1
    assert snapshot["notices"]
    assert all(isinstance(notice, str) for notice in snapshot["notices"])


def test_recent_history_is_limited_without_losing_aggregate_progress(job):
    events = [checked(position, total=20) for position in range(1, 16)]
    snapshot = read_snapshot(job(events=events, total=20), now=NOW, process_probe=alive)
    assert len(snapshot["recent"]) == 12
    assert {event["position"] for event in snapshot["recent"]} == set(range(4, 16))
    assert snapshot["progress"]["processed"] == 15
    assert snapshot["progress"]["verified_rows"] == 300


def test_missing_pointer_is_unavailable_without_creating_files(tmp_path):
    snapshot = read_snapshot(tmp_path, now=NOW, process_probe=absent)
    assert snapshot["state"] == "unavailable"
    assert snapshot["notices"]
    assert list(tmp_path.iterdir()) == []


def test_pointer_to_missing_status_is_unavailable(job):
    root = job()
    (root / "data" / "runs" / "test-job" / "status.json").unlink()
    snapshot = read_snapshot(root, now=NOW, process_probe=absent)
    assert snapshot["state"] == "unavailable"
    assert snapshot["notices"]


def test_invalid_status_json_is_unavailable_and_next_read_recovers(job):
    root = job()
    status_file = root / "data" / "runs" / "test-job" / "status.json"
    valid_status = status_file.read_text(encoding="utf-8")
    status_file.write_text('{"status":', encoding="utf-8")
    broken = read_snapshot(root, now=NOW, process_probe=alive)
    assert broken["state"] == "unavailable"
    assert broken["notices"]

    status_file.write_text(valid_status, encoding="utf-8")
    recovered = read_snapshot(root, now=NOW, process_probe=alive)
    assert recovered["state"] == "running"
    assert recovered["progress"]["processed"] == 1


def write_daemon(root, **overrides):
    state = {
        "status": "watching", "daemon_pid": 303, "started_at": STARTED,
        "updated_at": NOW.isoformat(), "job_dir": str(root / "data" / "runs" / "test-job"),
        "end_date": "2026-09-30", "restart_count": 2, "consecutive_restarts": 1,
        "next_restart_at": None, "last_reason": "collector_exited",
        "policy": {"restart_delay_seconds": 5},
    }
    state.update(overrides)
    path = root / "data" / "daemon-state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state), encoding="utf-8")
    return state


def test_missing_daemon_does_not_change_legacy_monitoring(job):
    snapshot = read_snapshot(job(), now=NOW, process_probe=alive)
    assert snapshot["daemon"] is None
    assert snapshot["state"] == "running"
    assert snapshot["progress"]["processed"] == 1
    assert not any("自动守护" in notice for notice in snapshot["notices"])


@pytest.mark.parametrize("status", ["backoff", "cooldown"])
def test_live_daemon_wait_is_separate_from_stopped_collector_and_preserves_progress(job, status):
    root = job()
    next_restart = (NOW + timedelta(seconds=10)).isoformat()
    recorded = write_daemon(root, status=status, next_restart_at=next_restart)
    probes = []

    def probe(pid, started_at):
        probes.append((pid, started_at))
        return pid == 303

    before = {str(path): path.read_bytes() for path in root.rglob("*") if path.is_file()}
    snapshot = read_snapshot(root, now=NOW, process_probe=probe)
    assert snapshot["daemon"] == {**recorded, "alive": True}
    assert (303, STARTED) in probes
    assert snapshot["state"] == "stopped"
    assert snapshot["processes"] == {"collector": False, "supervisor": False}
    assert snapshot["progress"]["processed"] == 1
    assert snapshot["progress"]["verified_rows"] == 20
    after = {str(path): path.read_bytes() for path in root.rglob("*") if path.is_file()}
    assert before == after


@pytest.mark.parametrize("status", ["watching", "backoff", "cooldown", "waiting_for_process_identity", "idle"])
def test_saved_active_daemon_status_does_not_prove_liveness(job, status):
    root = job()
    write_daemon(root, status=status)
    snapshot = read_snapshot(root, now=NOW, process_probe=lambda pid, _: pid != 303)
    assert snapshot["daemon"]["alive"] is False
    assert snapshot["state"] == "running"
    assert any("自动守护进程已退出" in notice for notice in snapshot["notices"])


def test_uncertain_daemon_identity_is_not_reported_as_live(job):
    root = job()
    write_daemon(root)
    snapshot = read_snapshot(root, now=NOW, process_probe=lambda pid, _: None if pid == 303 else True)
    assert snapshot["daemon"]["alive"] is None
    assert snapshot["state"] == "running"
    assert any("无法确认自动守护进程" in notice for notice in snapshot["notices"])


@pytest.mark.parametrize("overrides", [{"daemon_pid": True}, {"daemon_pid": "303"},
                                      {"started_at": None}, {"started_at": "invalid"}])
def test_invalid_daemon_identity_is_not_probed_or_allowed_to_break_collection_status(job, overrides):
    root = job()
    write_daemon(root, **overrides)
    probes = []

    def probe(pid, started_at):
        probes.append(pid)
        return True

    snapshot = read_snapshot(root, now=NOW, process_probe=probe)
    assert snapshot["daemon"]["alive"] is None
    assert probes == [202, 101]
    assert snapshot["state"] == "running"


def test_invalid_daemon_file_keeps_collection_progress_and_recovers_on_next_read(job):
    root = job()
    write_daemon(root)
    path = root / "data" / "daemon-state.json"
    path.write_text('{"status":', encoding="utf-8")
    snapshot = read_snapshot(root, now=NOW, process_probe=alive)
    assert snapshot["daemon"] == {"status": "unknown", "alive": None}
    assert snapshot["state"] == "running"
    assert snapshot["progress"]["processed"] == 1
    assert any("暂时无法读取自动守护状态" in notice for notice in snapshot["notices"])

    write_daemon(root)
    recovered = read_snapshot(root, now=NOW, process_probe=alive)
    assert recovered["daemon"]["alive"] is True


def test_daemon_remains_visible_before_first_collection_pointer(tmp_path):
    write_daemon(tmp_path, status="backoff")
    snapshot = read_snapshot(tmp_path, now=NOW, process_probe=alive)
    assert snapshot["state"] == "unavailable"
    assert snapshot["daemon"]["status"] == "backoff"
    assert snapshot["daemon"]["alive"] is True


def test_daemon_uses_configured_data_directory(tmp_path):
    write_daemon(tmp_path)
    (tmp_path / "data").rename(tmp_path / "custom-data")
    (tmp_path / "config.json").write_text(json.dumps({"data_dir": "custom-data"}), encoding="utf-8")
    snapshot = read_snapshot(tmp_path, now=NOW, process_probe=alive)
    assert snapshot["daemon"]["alive"] is True
    assert snapshot["daemon"]["restart_count"] == 2


@pytest.mark.parametrize("last_scope_status, collection_status", [("completed", "completed"), ("needs_review", "incomplete")])
def test_daily_idle_preserves_scope_result_and_exposes_next_collection(job, last_scope_status, collection_status):
    root = job(recorded=collection_status)
    schedule = "2026-10-02T20:00:00+08:00"
    recorded = write_daemon(root, mode="daily", status="idle", next_collection_at=schedule,
                            finished_end_date="2026-10-01", last_scope_status=last_scope_status)
    snapshot = read_snapshot(root, now=NOW, process_probe=lambda pid, _: pid == 303)
    assert snapshot["daemon"] == {**recorded, "alive": True}
    assert snapshot["state"] == collection_status
    assert snapshot["processes"]["collector"] is False
    assert not any("自动守护" in notice for notice in snapshot["notices"])


def test_idle_with_unconfirmed_identity_is_not_reported_as_running(job):
    root = job(recorded="completed")
    write_daemon(root, mode="daily", status="idle", next_collection_at="2026-10-02T20:00:00+08:00")
    snapshot = read_snapshot(root, now=NOW, process_probe=lambda pid, _: None if pid == 303 else False)
    assert snapshot["daemon"]["alive"] is None
    assert any("无法确认自动守护进程" in notice for notice in snapshot["notices"])
