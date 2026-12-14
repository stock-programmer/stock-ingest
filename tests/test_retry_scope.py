"""Rate-bounded, targeted scope recovery. All jobs and launches are test doubles."""
from datetime import date, datetime
import json

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy, retry_selection


class Clock:
    value = datetime.fromisoformat("2026-10-02T11:00:00+08:00").timestamp()

    def __call__(self):
        return self.value


@pytest.fixture
def setup(tmp_path):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    clock, launches = Clock(), []
    daemon = Daemon(config, None, Policy(), clock=clock, follow_latest=True,
                    process_probe=lambda *_: False, reconcile=False)
    daemon.launcher = lambda job: launches.append((job, daemon.state.get("retry_symbols"))) or 999
    return daemon, clock, launches


def write_job(daemon, result, events=()):
    job = daemon.data / "runs" / f"job-{len(list(daemon.data.glob('runs/*')))}"
    job.mkdir(parents=True)
    state = {"status": result.get("status", "failed"), "started_at": "2026-10-02T10:00:00+08:00",
             "collector_pid": 101, "supervisor_pid": 102, "exit_code": 2,
             "command": ["python", "collect", "--end", "2026-10-01"]}
    if result:
        state["result"] = {"event": "run_finished", **result}
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    (job / "progress.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    (daemon.data / "current-collection.json").write_text(json.dumps({
        "job_dir": str(job), "end_date": "2026-10-01", "started_at": state["started_at"]}), encoding="utf-8")
    return job, state


def test_completed_scope_survives_unknown_pid_and_daemon_reload(setup):
    daemon, clock, launches = setup
    write_job(daemon, {"status": "incomplete", "restartable": False, "stop_reason": "pending_data_review"})
    assert daemon.tick() and daemon.state["status"] == "idle"
    daemon.probe = lambda *_: None
    assert daemon.tick() and daemon.state["status"] == "waiting_for_process_identity"
    resumed = Daemon(daemon.config, None, Policy(), clock=clock, follow_latest=True,
                     process_probe=lambda *_: False, reconcile=False)
    resumed.launcher = daemon.launcher
    assert resumed.tick() and resumed.state["status"] == "idle"
    assert resumed.state["finished_end_date"] == "2026-10-01"
    assert not launches


def test_scope_retry_budget_survives_long_running_workers_and_restart(setup):
    daemon, clock, launches = setup
    daemon.state.update(scope_retry_end="2026-10-01", scope_retry_count=2)
    job, state = write_job(daemon, {})
    daemon.probe = lambda *_: True
    assert daemon.tick()  # Worker ran long enough to reset only burst backoff.
    assert daemon.state["consecutive_restarts"] == 0
    assert daemon.state["scope_retry_count"] == 2
    resumed = Daemon(daemon.config, None, Policy(), clock=clock, follow_latest=True,
                     process_probe=lambda *_: False, reconcile=False)
    resumed.launcher = daemon.launcher
    assert resumed.tick()
    assert resumed.state["status"] == "cooldown"
    assert resumed.state["last_reason"] == "collector_crashed"
    assert resumed.state["scope_retry_count"] == 2
    assert datetime.fromisoformat(resumed.state["next_restart_at"]).timestamp() == clock.value + 900
    assert not launches


def test_only_transient_symbols_launch_and_success_preserves_review(setup):
    daemon, clock, launches = setup
    job, state = write_job(daemon, {"status": "incomplete", "restartable": True,
        "retry_symbols": ["sh.600012"], "review_symbols": ["sh.600099"], "unprocessed": 0})
    assert daemon.tick() and daemon.state["status"] == "backoff"
    clock.value += 11
    assert daemon.tick()
    assert launches[-1][1] == ["sh.600012"]
    assert daemon.state["scope_retry_count"] == 1
    pointer = json.loads((daemon.data / "current-collection.json").read_text())
    assert pointer["scope_retry_count"] == 1  # Durable before child launch.
    job, state = write_job(daemon, {"status": "completed", "retry_symbols": [], "review_symbols": []})
    assert daemon.tick()
    assert daemon.state["last_scope_status"] == "needs_review"
    assert daemon.state["status"] == "idle"


def test_unchanged_retry_targets_wait_for_cooldown_before_more_requests(setup):
    daemon, clock, launches = setup
    daemon.state.update(scope_retry_end="2026-10-01", scope_retry_count=1,
                        last_retry_symbols=["sh.600012"])
    write_job(daemon, {"status": "incomplete", "restartable": True, "retry_symbols": ["sh.600012"]})
    assert daemon.tick()
    assert daemon.state["status"] == "cooldown"
    assert datetime.fromisoformat(daemon.state["next_restart_at"]).timestamp() == clock.value + 900
    assert not launches
    clock.value += 899
    assert daemon.tick() and not launches
    clock.value += 1
    assert daemon.tick()
    assert launches[-1][1] == ["sh.600012"]


def test_new_publication_resets_retry_budget_and_targets(setup):
    daemon, clock, launches = setup
    write_job(daemon, {"status": "completed", "restartable": False})
    assert daemon.tick()
    daemon.state.update(scope_retry_end="2026-10-01", scope_retry_count=2, retry_symbols=["sh.600012"])
    clock.value = datetime.fromisoformat("2026-10-02T20:01:00+08:00").timestamp()
    assert daemon.tick()
    assert launches[-1][1] is None
    assert daemon.state["scope_retry_count"] == 0


def test_crashed_targeted_retry_never_expands_to_all_symbols(setup):
    daemon, clock, launches = setup
    daemon.state.update(scope_retry_end="2026-10-01", scope_retry_count=1,
                        last_retry_symbols=["sh.600012"])
    write_job(daemon, {})
    assert daemon.tick()
    clock.value += 11
    assert daemon.tick()
    assert launches[-1][1] == ["sh.600012"]
    assert daemon.state["scope_retry_count"] == 2


def test_legacy_journal_retry_excludes_data_errors_and_recovered_failures():
    state = {"result": {"unprocessed": 0, "restartable": True}}
    events = [
        {"event": "security_checked", "symbol": "sh.600001", "errors": 1, "failure_details": []},
        {"event": "security_checked", "symbol": "sh.600002", "failure_details": [
            {"attempts": [{"retryable": True}, {"retryable": False}]}]},
        {"event": "security_checked", "symbol": "sh.600003", "failure_details": [
            {"attempts": [{"retryable": True}, {"retryable": True}]}]},
    ]
    assert retry_selection(state, events) == ["sh.600003"]


def test_unknown_legacy_unvisited_scope_does_not_restart_whole_market(setup):
    daemon, _, launches = setup
    write_job(daemon, {"status": "incomplete", "restartable": True, "unprocessed": 10})
    assert daemon.tick()
    assert daemon.state["last_reason"] == "retry_scope_unavailable"
    assert not launches


@pytest.mark.parametrize("value", [-1, 1.5, True])
def test_scope_retry_limit_is_a_nonnegative_integer(value):
    with pytest.raises(ValueError):
        Policy(scope_retry_limit=value)


def test_zero_scope_retry_limit_stops_before_first_supplement(setup):
    daemon, _, launches = setup
    daemon.policy = Policy(scope_retry_limit=0)
    write_job(daemon, {"status": "incomplete", "restartable": True, "retry_symbols": ["sh.600012"]})
    assert daemon.tick()
    assert daemon.state["last_reason"] == "scope_retry_limit_reached"
    assert not launches
