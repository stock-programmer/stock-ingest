"""Offline outage/recovery scenarios using persisted state and a controllable clock."""
from datetime import date, datetime
import json

from filelock import FileLock
import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy


END = "2026-10-09"
TARGETS = ["sh.600012"]


@pytest.fixture
def scenario(tmp_path):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    clock = [datetime.fromisoformat("2026-10-10T11:00:00+08:00").timestamp()]
    launches = []

    def make(policy=Policy(), daily=True):
        daemon = Daemon(config, None if daily else date.fromisoformat(END), policy,
                        follow_latest=daily, clock=lambda: clock[0],
                        process_probe=lambda *_: False, reconcile=False)
        daemon.launcher = lambda job: launches.append((job, daemon.state["retry_symbols"])) or 999
        return daemon

    return make, clock, launches


def finish_job(daemon, *, count=2, result=None, reason="source_transport_error", retry_after=0):
    job = daemon.data / "runs" / f"job-{len(list(daemon.data.glob('runs/*')))}"
    job.mkdir(parents=True)
    result = result if result is not None else {
        "status": "incomplete", "restartable": True, "stop_reason": reason,
        "retry_after_seconds": retry_after, "retry_symbols": TARGETS, "review_symbols": [],
    }
    state = {"status": "failed", "started_at": "2026-10-10T10:00:00+08:00",
             "collector_pid": 101, "supervisor_pid": 102, "exit_code": 2,
             "command": ["python", "collect", "--end", END, "--symbols", ",".join(TARGETS)],
             "result": {"event": "run_finished", **result}}
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    (job / "progress.jsonl").write_text(json.dumps(state["result"]) + "\n", encoding="utf-8")
    (daemon.data / "current-collection.json").write_text(json.dumps({
        "job_dir": str(job), "end_date": END, "started_at": state["started_at"],
        "symbols": TARGETS, "scope_retry_count": count, "scope_full_run_seen": True,
    }), encoding="utf-8")
    return job


@pytest.mark.parametrize("daily", [False, True])
def test_long_outage_retries_beyond_budget_then_completes_without_repeating(scenario, daily):
    make, clock, launches = scenario
    daemon = make(daily=daily)
    for count in range(2, 6):
        finish_job(daemon, count=count)
        assert daemon.tick()
        assert daemon.state["status"] == "cooldown"
        deadline = daemon.state["next_restart_at"]
        assert datetime.fromisoformat(deadline).timestamp() == clock[0] + 900
        clock[0] += 899
        daemon = make(daily=daily)  # Process restarts cannot bypass or extend the wait.
        assert daemon.tick()
        assert daemon.state["next_restart_at"] == deadline
        assert len(launches) == count - 2
        clock[0] += 1
        assert daemon.tick()
        assert launches[-1][1] == TARGETS
        assert daemon.state["scope_retry_count"] == count + 1
    finish_job(daemon, count=6, result={"status": "completed", "restartable": False,
                                      "retry_symbols": [], "review_symbols": []})
    assert daemon.tick() is daily
    assert daemon.state["status"] == ("idle" if daily else "completed")
    for _ in range(3):
        assert daemon.tick() is daily
    assert len(launches) == 4


def test_long_retry_after_survives_reloads_and_collector_lock(scenario):
    make, clock, launches = scenario
    daemon = make()
    finish_job(daemon, reason="source_rate_limited", retry_after=1800)
    assert daemon.tick()
    deadline = daemon.state["next_restart_at"]
    clock[0] += 1799
    daemon = make()
    assert daemon.tick() and not launches
    assert daemon.state["next_restart_at"] == deadline
    clock[0] += 1
    with FileLock(str(daemon.config.root / ".collector.lock"), timeout=0):
        assert daemon.tick() and not launches
    assert daemon.tick()
    assert len(launches) == 1 and launches[0][1] == TARGETS


@pytest.mark.parametrize("daily", [False, True])
def test_legacy_exhausted_scope_reopens_from_original_evidence(scenario, daily):
    make, clock, launches = scenario
    daemon = make(daily=daily)
    job = finish_job(daemon)
    daemon.state.pop("retry_recovery_version")
    daemon.save(status="idle" if daily else "needs_review", job_dir=str(job), handled_job=str(job),
                last_reason="scope_already_finished" if daily else "scope_retry_limit_reached",
                last_scope_status="needs_review", finished_end_date=END,
                scope_retry_end=END, scope_retry_count=2, scope_full_run_seen=True,
                retry_symbols=None, last_retry_symbols=TARGETS)
    daemon = make(daily=daily)
    assert daemon.tick()
    assert daemon.state["status"] == "cooldown"
    assert daemon.state["retry_symbols"] == TARGETS
    clock[0] += 900
    assert daemon.tick()
    assert len(launches) == 1


@pytest.mark.parametrize("reason", ["pending_data_review", "permanent_source_failures",
                                    "source_access_denied", "configuration_error"])
def test_legacy_review_or_permanent_failure_is_not_reopened(scenario, reason):
    make, _, launches = scenario
    daemon = make()
    job = finish_job(daemon, result={"status": "incomplete", "restartable": False,
                                     "stop_reason": reason, "retry_symbols": TARGETS})
    daemon.state.pop("retry_recovery_version")
    daemon.save(status="idle", job_dir=str(job), handled_job=str(job), last_scope_status="needs_review",
                finished_end_date=END, scope_retry_end=END, scope_retry_count=2)
    daemon = make()
    assert daemon.tick()
    assert daemon.state["status"] == "idle"
    assert not launches


@pytest.mark.parametrize("marker", ["daemon.stop", "collector.stop"])
def test_user_stop_prevents_outage_recovery(scenario, marker):
    make, clock, launches = scenario
    daemon = make()
    finish_job(daemon)
    assert daemon.tick()
    (daemon.data / marker).write_text("operator stopped", encoding="utf-8")
    clock[0] += 900
    daemon = make()
    assert not daemon.tick()
    assert daemon.state["status"] == "stopped"
    assert not launches


def test_disabling_retries_keeps_legacy_exhausted_scope_stopped(scenario):
    make, _, launches = scenario
    daemon = make()
    job = finish_job(daemon)
    daemon.state.pop("retry_recovery_version")
    daemon.save(status="idle", job_dir=str(job), handled_job=str(job), last_scope_status="needs_review",
                finished_end_date=END, scope_retry_end=END, scope_retry_count=2)
    daemon = make(Policy(scope_retry_limit=0))
    assert daemon.tick()
    assert daemon.state["status"] == "idle"
    assert not launches
