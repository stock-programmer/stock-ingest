"""Daily supervision scheduling with fake clocks/workers; no DB or market calls."""
from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path

import pytest
from filelock import FileLock

from stock_ingest.config import Config
import stock_ingest.daemon as daemon_module
from stock_ingest.daemon import Daemon, Policy, main


class Clock:
    def __init__(self, local_time="2026-10-01T19:00:00+08:00"):
        self.set(local_time)

    def set(self, local_time):
        self.value = datetime.fromisoformat(local_time).timestamp()

    def __call__(self):
        return self.value


@pytest.fixture
def config(tmp_path):
    return Config(tmp_path, date(2026, 6, 1), "postgresql://invalid-do-not-connect/test", tmp_path / "data")


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def job(config, clock, end="2026-09-30", *, status="completed", reason="completed"):
    directory = config.data_dir / "runs" / "fake-existing"
    result = {"event": "run_finished", "status": status, "restartable": False,
              "stop_reason": reason, "end": "2026-09-30"}
    stamp = datetime.fromtimestamp(clock(), timezone.utc).isoformat()
    state = {"status": status, "started_at": stamp, "collector_pid": 101,
             "supervisor_pid": 102, "command": ["fake-worker", "--end", end],
             "exit_code": 0 if status == "completed" else 2, "result": result}
    if status == "running":
        state.pop("result")
        state.pop("exit_code")
    write_json(directory / "status.json", state)
    write_json(config.data_dir / "current-collection.json", {
        "job_dir": str(directory), "started_at": stamp, "end_date": end})
    return directory, state


def daily(config, clock, launches, *, alive=False):
    daemon = Daemon(config, None, Policy(), clock=clock, reconcile=False,
                    process_probe=lambda *_: alive, follow_latest=True)
    daemon.launcher = lambda directory: launches.append((directory, daemon.end)) or 123
    return daemon


@pytest.mark.parametrize("time, end", [
    ("2026-10-01T19:59:59+08:00", date(2026, 9, 30)),
    ("2026-10-01T20:00:00+08:00", date(2026, 10, 1)),
    ("2026-10-02T00:00:00+08:00", date(2026, 10, 1)),
])
def test_startup_uses_shanghai_publication_cutoff(config, time, end):
    launches = []
    daemon = daily(config, Clock(time), launches)
    assert daemon.tick()
    assert launches[0][1] == end
    assert daemon.state["mode"] == "daily"


@pytest.mark.parametrize("status, reason, last_scope", [
    ("completed", "completed", "completed"),
    ("incomplete", "pending_data_review", "needs_review"),
])
def test_same_day_completion_or_review_idles_until_publication(config, status, reason, last_scope):
    clock, launches = Clock(), []
    job(config, clock, status=status, reason=reason)
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["status"] == "idle"
    assert daemon.state["last_scope_status"] == last_scope
    assert daemon.state["finished_end_date"] == "2026-09-30"
    assert daemon.state["next_collection_at"] == "2026-10-01T20:00:00+08:00"
    for _ in range(3):
        assert daemon.tick()
    clock.set("2026-10-01T19:59:59+08:00")
    assert daemon.tick()
    assert not launches
    clock.set("2026-10-01T20:00:00+08:00")
    assert daemon.tick()
    assert [end for _, end in launches] == [date(2026, 10, 1)]


def test_requested_holiday_scope_is_not_confused_with_report_trading_end(config):
    clock, launches = Clock("2026-10-04T21:00:00+08:00"), []
    job(config, clock, end="2026-10-04")  # Report still ends September 30.
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["finished_end_date"] == "2026-10-04"
    clock.set("2026-10-05T19:59:59+08:00")
    resumed = daily(config, clock, launches)
    assert resumed.tick()
    assert resumed.state["status"] == "idle"
    assert not launches


def test_reboot_after_several_days_launches_one_catchup_scope(config):
    clock, launches = Clock(), []
    job(config, clock)
    first = daily(config, clock, launches)
    assert first.tick()
    clock.set("2026-10-12T10:00:00+08:00")
    resumed = daily(config, clock, launches)
    assert resumed.tick()
    assert [end for _, end in launches] == [date(2026, 10, 11)]
    pointer = json.loads((config.data_dir / "current-collection.json").read_text())
    assert pointer["end_date"] == "2026-10-11"


def test_live_older_scope_finishes_before_latest_scope_launches(config):
    clock, launches = Clock("2026-10-02T21:00:00+08:00"), []
    directory, state = job(config, clock, status="running")
    daemon = daily(config, clock, launches, alive=True)
    assert daemon.tick()
    assert daemon.state["last_reason"] == "collector_alive"
    assert daemon.state["active_end_date"] == "2026-09-30"
    assert not launches
    daemon.probe = lambda *_: False
    state.update(status="completed", exit_code=0,
                 result={"event": "run_finished", "status": "completed"})
    write_json(directory / "status.json", state)
    assert daemon.tick()
    assert not launches
    assert daemon.tick()
    assert [end for _, end in launches] == [date(2026, 10, 2)]


def test_daily_restart_preserves_rate_limit_deadline_across_date_advance(config):
    clock, launches = Clock("2026-10-01T19:59:58+08:00"), []
    job(config, clock, status="running")
    first = daily(config, clock, launches)
    assert first.tick()
    assert first.state["status"] == "backoff"
    deadline = first.state["next_restart_at"]
    clock.set("2026-10-01T20:00:03+08:00")
    resumed = daily(config, clock, launches)
    assert resumed.tick()
    assert resumed.state["next_restart_at"] == deadline
    assert not launches
    clock.set("2026-10-01T20:00:09+08:00")
    assert resumed.tick()
    assert [end for _, end in launches] == [date(2026, 10, 1)]
    assert resumed.state["restart_count"] == 1


@pytest.mark.parametrize("status", ["blocked", "stopped"])
def test_terminal_operator_states_survive_reboot_and_new_dates(config, status):
    clock, launches = Clock(), []
    write_json(config.data_dir / "daemon-state.json", {
        "status": status, "end_date": "2026-09-29", "last_reason": "configuration_error"})
    daemon = daily(config, clock, launches)
    assert daemon.tick() is False
    assert daemon.state["status"] == status
    assert not launches


def test_migrating_completed_fixed_watchdog_waits_for_next_scope(config):
    clock, launches = Clock(), []
    directory, _ = job(config, clock)
    write_json(config.data_dir / "daemon-state.json", {
        "status": "completed", "end_date": "2026-09-30", "handled_job": str(directory)})
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["status"] == "idle"
    assert not launches


@pytest.mark.parametrize("corrupt_path", ["daemon-state.json", "current-collection.json", "job-status"])
def test_damaged_state_recovers_backup_and_adopts_live_job(config, corrupt_path):
    clock, launches = Clock(), []
    directory, _ = job(config, clock, status="running")
    write_json(config.data_dir / "daemon-state.json", {
        "status": "watching", "end_date": "2026-09-30", "job_dir": str(directory)})
    path = directory / "status.json" if corrupt_path == "job-status" else config.data_dir / corrupt_path
    path.with_suffix(path.suffix + ".bak").write_bytes(path.read_bytes())
    path.write_bytes(b"\0" * 64)
    daemon = daily(config, clock, launches, alive=True)
    assert daemon.tick()
    assert daemon.state["last_reason"] == "collector_alive"
    assert not launches
    assert list(path.parent.glob(path.name + ".corrupt-*"))


def test_damaged_state_without_backup_can_recover_from_current_job(config):
    clock, launches = Clock(), []
    job(config, clock)
    (config.data_dir / "daemon-state.json").write_bytes(b"\0" * 256)
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["status"] == "idle"
    assert not launches


def test_damaged_job_status_without_backup_recovers_after_grace_and_backoff(config):
    clock, launches = Clock(), []
    directory, _ = job(config, clock, status="running")
    (directory / "status.json").write_bytes(b"\0" * 256)
    daemon = daily(config, clock, launches)
    assert daemon.tick()
    assert daemon.state["last_reason"] == "waiting_for_runner_status"
    clock.set("2026-10-01T19:00:31+08:00")
    assert daemon.tick()
    assert daemon.state["status"] == "backoff"
    assert not launches
    clock.set("2026-10-01T19:00:42+08:00")
    with FileLock(str(config.root / ".collector.lock"), timeout=0):
        assert daemon.tick()
        assert not launches
        assert daemon.state["restart_count"] == 0
    assert daemon.tick()
    assert len(launches) == 1
    assert daemon.state["restart_count"] == 1


def test_lost_pointer_uses_known_job_to_avoid_second_worker(config):
    clock, launches = Clock(), []
    directory, _ = job(config, clock, status="running")
    write_json(config.data_dir / "daemon-state.json", {
        "status": "watching", "end_date": "2026-09-30", "job_dir": str(directory)})
    (config.data_dir / "current-collection.json").write_bytes(b"\0" * 256)
    daemon = daily(config, clock, launches, alive=True)
    assert daemon.tick()
    assert daemon.state["last_reason"] == "collector_alive"
    assert not launches


def test_config_json_remains_strict(config):
    path = config.root / "config.json"
    path.write_bytes(b"\0" * 256)
    with pytest.raises(ValueError):
        main(["--config", str(path), "run", "--follow-latest"])


def test_cli_scope_modes_are_mutually_exclusive():
    with pytest.raises(SystemExit) as result:
        main(["run", "--follow-latest", "--end", "2026-09-30"])
    assert result.value.code == 2


def test_daily_stop_marker_prevents_new_work(config):
    clock, launches = Clock(), []
    daemon = daily(config, clock, launches)
    (config.data_dir / "daemon.stop").write_text("user stop", encoding="utf-8")
    assert daemon.tick() is False
    assert not launches


def test_daily_runner_refreshes_metadata_and_leaves_start_for_db_checkpoints(config, monkeypatch):
    commands = []

    class FakeProcess:
        pid = 123

        def __init__(self, command, **kwargs):
            commands.append(command)

    monkeypatch.setattr(daemon_module.subprocess, "Popen", FakeProcess)
    daemon = Daemon(config, None, Policy(), follow_latest=True, clock=Clock(), reconcile=False)
    daemon._launch(config.data_dir / "runs" / "fake-only")
    assert "--sync-metadata" in commands[0]
    assert "--start" not in commands[0]
    assert commands[0][commands[0].index("--end") + 1] == "2026-09-30"
