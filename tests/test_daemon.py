"""Watchdog policy and local fake-worker tests; never contact market providers."""
from __future__ import annotations

from datetime import date, datetime, timezone
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import time

import pytest

from filelock import FileLock

from stock_ingest.config import Config
import stock_ingest.daemon as daemon_module
from stock_ingest.daemon import (Daemon, Decision, Policy, _started_before_boot,
                                 backoff_delay, decide_restart, tracked_process_alive)


def finished(status="incomplete", **fields):
    return {"event": "run_finished", "status": status, **fields}


def test_policy_defaults_are_bounded_and_keep_retries_serial():
    policy = Policy.from_dict({})
    assert tuple(policy.restart_delays) == (10, 30, 60, 120, 300)
    assert policy.burst_limit == 5
    assert policy.cooldown_seconds == 900
    assert policy.stable_reset_seconds == 600
    assert policy.poll_seconds == 2


@pytest.mark.parametrize("started, uptime_ms, expected", [
    ("2026-09-30T20:00:00+08:00", 3_600_000, True),
    ("2026-10-01T10:30:00+08:00", 3_600_000, False),
    ("2026-10-01T09:56:00+08:00", 3_600_000, False),  # Inside 5-minute margin.
    ("2026-10-01T09:54:00+08:00", 3_600_000, True),
    ("2026-10-01T09:54:00", 3_600_000, False),  # Ambiguous timezone.
    ("2026-09-30T20:00:00+08:00", 86_400_000, False),  # Sleep/long kernel uptime.
    ("2026-10-01T12:00:00+08:00", 3_600_000, False),
    ("invalid", 3_600_000, False),
    (None, 3_600_000, False),
    ("2026-09-30T20:00:00+08:00", 0, False),
    ("2026-09-30T20:00:00+08:00", -1, False),
    ("2026-09-30T20:00:00+08:00", True, False),
])
def test_boot_boundary_is_conservative(started, uptime_ms, expected):
    wall = datetime.fromisoformat("2026-10-01T11:00:00+08:00").timestamp()
    assert _started_before_boot(started, wall, uptime_ms) is expected
    assert not _started_before_boot(started, math.nan, uptime_ms)


def fake_access_denied_kernel(monkeypatch, *, uptime=3_600_000, wall_times=None):
    class Function:
        def __init__(self, call):
            self.call = call

        def __call__(self, *args):
            return self.call(*args)

    class Kernel:
        def __init__(self):
            self.open_count = 0
            self.GetTickCount64 = Function(self.tick)
            self.OpenProcess = Function(self.open)
            self.WaitForSingleObject = Function(lambda *_: 258)
            self.GetProcessTimes = Function(lambda *_: 0)
            self.CloseHandle = Function(lambda *_: None)

        def tick(self):
            if isinstance(uptime, Exception):
                raise uptime
            return uptime

        def open(self, *_):
            self.open_count += 1
            if hasattr(daemon_module.ctypes, "set_last_error"):
                daemon_module.ctypes.set_last_error(5)
            return 0

    kernel = Kernel()
    monkeypatch.setattr(daemon_module.sys, "platform", "win32")
    monkeypatch.setattr(daemon_module.ctypes, "WinDLL", lambda *_args, **_kwargs: kernel, raising=False)
    if not hasattr(daemon_module.ctypes, "get_last_error"):
        monkeypatch.setattr(daemon_module.ctypes, "get_last_error", lambda: 5, raising=False)
    wall = datetime.fromisoformat("2026-10-01T11:00:00+08:00").timestamp()
    readings = iter(wall_times) if wall_times else None
    monkeypatch.setattr(daemon_module.time, "time", lambda: next(readings) if readings else wall)
    return kernel


def test_previous_boot_pid_is_absent_even_if_pid_is_reused_by_protected_process(monkeypatch):
    kernel = fake_access_denied_kernel(monkeypatch)
    assert tracked_process_alive(101, "2026-09-30T20:00:00+08:00") is False
    assert kernel.open_count == 0


@pytest.mark.parametrize("uptime", [3_600_000, 0, OSError("clock unavailable")])
def test_current_or_unconfirmed_boot_keeps_access_denied_process_unknown(monkeypatch, uptime):
    kernel = fake_access_denied_kernel(monkeypatch, uptime=uptime)
    assert tracked_process_alive(101, "2026-10-01T10:30:00+08:00") is None
    assert kernel.open_count == 1


def test_boot_sampling_clock_jump_does_not_declare_old_process_absent(monkeypatch):
    wall = datetime.fromisoformat("2026-10-01T11:00:00+08:00").timestamp()
    kernel = fake_access_denied_kernel(monkeypatch, wall_times=[wall, wall + 120])
    assert tracked_process_alive(101, "2026-09-30T20:00:00+08:00") is None
    assert kernel.open_count == 1


@pytest.mark.parametrize("values", [
    {"restart_delays": []},
    {"restart_delays": [0]},
    {"restart_delays": [-1]},
    {"restart_delays": [math.nan]},
    {"restart_delays": [math.inf]},
    {"restart_delays": [True]},
    {"burst_limit": 0},
    {"burst_limit": -1},
    {"burst_limit": 1.5},
    {"burst_limit": True},
    {"cooldown_seconds": 0},
    {"cooldown_seconds": -1},
    {"cooldown_seconds": math.nan},
    {"cooldown_seconds": math.inf},
    {"stable_reset_seconds": 0},
    {"stable_reset_seconds": -1},
    {"stable_reset_seconds": math.nan},
    {"poll_seconds": 0},
    {"poll_seconds": -1},
    {"poll_seconds": math.nan},
    {"poll_seconds": math.inf},
])
def test_policy_rejects_invalid_numeric_parameters(values):
    with pytest.raises((ValueError, TypeError)):
        Policy.from_dict(values)


@pytest.mark.parametrize("consecutive, delay, cooldown", [
    (1, 10, False), (2, 30, False), (3, 60, False),
    (4, 120, False), (5, 300, False), (6, 900, True), (20, 900, True),
])
def test_restart_backoff_enters_cooldown_after_the_burst(consecutive, delay, cooldown):
    assert backoff_delay(Policy(), consecutive) == (delay, cooldown)


@pytest.mark.parametrize("consecutive, retry_after, expected", [
    (1, 2, (10, False)), (1, 1500, (1500, False)),
    (6, 100, (900, True)), (6, 1500, (1500, True)),
])
def test_server_retry_after_is_a_lower_bound(consecutive, retry_after, expected):
    assert backoff_delay(Policy(), consecutive, retry_after) == expected


@pytest.mark.parametrize("exit_code", [1, 2, -1, None, 0])
def test_unexplained_exit_without_final_event_is_restartable(exit_code):
    decision = decide_restart({"status": "running"}, [
        {"event": "run_started", "run_id": "test-run", "symbols": 1}
    ], exit_code)
    assert decision.action == "restart"
    assert decision.reason


def test_successful_result_stops_even_after_earlier_retryable_failure():
    events = [
        {"event": "error", "restartable": True, "stop_reason": "source_transport_error"},
        finished("completed", errors=0, restartable=False, stop_reason="completed"),
    ]
    assert decide_restart({}, events, 0).action == "completed"


def test_legacy_saved_result_is_accepted_when_event_log_is_empty():
    state = {"status": "completed", "result": finished("completed", errors=0)}
    assert decide_restart(state, [], 0).action == "completed"


def test_empty_trading_calendar_is_a_normal_completion():
    events = [{"event": "no_trading_sessions", "start": "2026-10-01", "end": "2026-10-01"}]
    assert decide_restart({}, events, 0).action == "completed"


@pytest.mark.parametrize("event, action", [
    (finished(errors=7, source_failures=0, unprocessed=0,
              restartable=False, stop_reason="pending_data_review"), "needs_review"),
    (finished(errors=7, source_failures=0, unprocessed=0), "needs_review"),
    (finished(errors=0, source_failures=0, industry_pending={"sh.600001": "unmapped"},
              unprocessed=0), "needs_review"),
    (finished(errors=3, source_failures=3, restartable=True,
              stop_reason="consecutive_source_failures"), "restart"),
    ({"event": "error", "restartable": False, "stop_reason": "collector_lock_conflict"}, "blocked"),
    ({"event": "error", "restartable": False, "stop_reason": "configuration_error"}, "blocked"),
    ({"event": "error", "restartable": False, "stop_reason": "source_access_denied"}, "blocked"),
    ({"event": "error", "restartable": False, "stop_reason": "source_parse_error"}, "blocked"),
    ({"event": "error", "restartable": False, "stop_reason": "user_interrupted"}, "stopped"),
])
def test_explicit_and_legacy_terminal_decisions(event, action):
    assert decide_restart({}, [event], 2).action == action


@pytest.mark.parametrize("exit_code", [130, -1073741510, 3221225786])
def test_keyboard_interrupt_exit_codes_are_not_restarted(exit_code):
    assert decide_restart({}, [], exit_code).action == "stopped"


def test_rate_limit_retry_after_is_preserved():
    decision = decide_restart({}, [finished(
        restartable=True, stop_reason="source_rate_limited", retry_after_seconds=1234.5
    )], 2)
    assert decision.action == "restart"
    assert decision.retry_after_seconds == 1234.5


@pytest.mark.parametrize("status, expected", [(403, "blocked"), (429, "restart"), (503, "restart")])
def test_legacy_terminal_source_failure_uses_http_status(status, expected):
    events = [
        {"event": "security_checked", "failure_details": [{
            "role": "primary", "attempts": [{
                "http_status": status, "retry_after": "120", "error": f"HTTP {status}"}
            ]}]},
        finished(errors=3, source_failures=3, unprocessed=10,
                 stopped_reason="consecutive_source_failures"),
    ]
    decision = decide_restart({}, events, 2)
    assert decision.action == expected
    if status == 429:
        assert decision.retry_after_seconds >= 120


@pytest.mark.parametrize("reason", ["source_parse_error", "configuration_error", "source_redirect_error"])
def test_legacy_permanent_failures_are_not_restarted_for_unprocessed_stocks(reason):
    events = [
        {"event": "security_checked", "failure_details": [{
            "role": "primary", "attempts": [{
                "retryable": False, "stop_reason": reason, "error": "Unsupported response schema"}
            ]}]},
        finished(errors=3, source_failures=3, unprocessed=4000,
                 stopped_reason="consecutive_source_failures"),
    ]
    assert decide_restart({}, events, 2).action == "needs_review"


@pytest.fixture
def config(tmp_path):
    # Deliberately unusable DSN: no test may touch a real ingestion database.
    return Config(tmp_path, date(2026, 6, 1), "postgresql://invalid-do-not-connect/test", tmp_path / "data")


class FakeClock:
    def __init__(self):
        self.value = time.time()

    def __call__(self):
        return self.value


def dead_job(config, *, events=None):
    job = config.data_dir / "runs" / "test-dead-worker"
    job.mkdir(parents=True)
    stamp = datetime.now(timezone.utc).isoformat()
    state = {"status": "running", "started_at": stamp, "collector_pid": 0, "supervisor_pid": 0}
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    (job / "progress.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (events or [])), encoding="utf-8")
    (config.data_dir / "current-collection.json").write_text(json.dumps({
        "job_dir": str(job), "started_at": stamp}), encoding="utf-8")
    return job


def test_daemon_restart_preserves_backoff_deadline(config):
    job = dead_job(config)
    clock = FakeClock()
    launches = []
    kwargs = {"process_probe": lambda *args: False,
              "launcher": lambda job: launches.append(job) or 12345,
              "clock": clock, "reconcile": False}
    first = Daemon(config, date(2026, 9, 30), Policy(), **kwargs)
    assert first.tick()
    assert first.state["status"] == "backoff"
    deadline = first.state["next_restart_at"]
    assert first.state["handled_job"] == str(job)
    clock.value += 9
    resumed = Daemon(config, date(2026, 9, 30), Policy(), **kwargs)
    assert resumed.tick()
    assert not launches
    assert resumed.state["next_restart_at"] == deadline
    clock.value += 1.01
    assert resumed.tick()
    assert len(launches) == 1
    assert resumed.state["restart_count"] == 1


def test_previous_boot_pids_allow_resume_but_still_obey_collector_lock(config, monkeypatch):
    fake_access_denied_kernel(monkeypatch)
    directory = dead_job(config)
    state = json.loads((directory / "status.json").read_text())
    state.update(started_at="2026-09-30T20:00:00+08:00", collector_pid=101, supervisor_pid=102)
    (directory / "status.json").write_text(json.dumps(state), encoding="utf-8")
    clock, launches = FakeClock(), []
    daemon = Daemon(config, date(2026, 9, 30), Policy(), clock=clock, reconcile=False,
                    launcher=lambda path: launches.append(path) or 123)
    assert daemon.tick()
    assert daemon.state["status"] == "backoff"
    clock.value += 11
    with FileLock(str(config.root / ".collector.lock"), timeout=0):
        assert daemon.tick()
        assert daemon.state["last_reason"] == "another_collector_active"
        assert not launches
    assert daemon.tick()
    assert len(launches) == 1


def test_cooldown_resets_burst_counter_and_eventually_resumes(config):
    clock = FakeClock()
    launches = []
    daemon = Daemon(config, date(2026, 9, 30), Policy(),
                    process_probe=lambda *args: False,
                    launcher=lambda job: launches.append(job) or 12345,
                    clock=clock, reconcile=False)
    daemon.state["consecutive_restarts"] = 5
    daemon.schedule(Decision("restart", "test_crash"), None)
    assert daemon.state["status"] == "cooldown"
    assert daemon.state["consecutive_restarts"] == 6
    clock.value += 899
    assert daemon.tick()
    assert not launches
    clock.value += 1.01
    assert daemon.tick()
    assert len(launches) == 1
    assert daemon.state["consecutive_restarts"] == 0


def test_collector_lock_prevents_second_worker(config):
    launches = []
    daemon = Daemon(config, date(2026, 9, 30), Policy(),
                    launcher=lambda job: launches.append(job) or 12345, reconcile=False)
    with FileLock(str(config.root / ".collector.lock"), timeout=0):
        assert daemon.tick()
    assert not launches
    assert daemon.state["last_reason"] == "another_collector_active"


def test_launch_intent_must_be_persisted_before_spawning(config, monkeypatch):
    launches = []
    daemon = Daemon(config, date(2026, 9, 30), Policy(),
                    launcher=lambda job: launches.append(job) or 12345, reconcile=False)
    monkeypatch.setattr(daemon.pointer_writer, "save", lambda state: False)
    with pytest.raises(OSError, match="persist"):
        daemon.launch()
    assert not launches


def test_custom_configuration_is_passed_to_the_restarted_runner(config, monkeypatch):
    custom = config.root / "custom-ingestion.json"
    launches = []

    class FakeProcess:
        pid = 12345

        def __init__(self, command, **kwargs):
            launches.append((command, kwargs))

    monkeypatch.setattr(daemon_module.subprocess, "Popen", FakeProcess)
    daemon = Daemon(config, date(2026, 9, 30), Policy(), config_path=custom, reconcile=False)
    job = config.data_dir / "runs" / "test-custom-config"
    assert daemon._launch(job) == 12345
    command, kwargs = launches[0]
    assert command[command.index("--config") + 1] == str(custom)
    assert command[command.index("--end") + 1] == "2026-09-30"
    assert kwargs["cwd"] == config.root


def test_process_identity_uncertainty_never_launches_a_second_worker(config):
    dead_job(config)
    launches = []
    daemon = Daemon(config, date(2026, 9, 30), Policy(),
                    process_probe=lambda *args: None,
                    launcher=lambda job: launches.append(job) or 12345, reconcile=False)
    assert daemon.tick()
    assert daemon.state["status"] == "waiting_for_process_identity"
    assert not launches


def test_stop_marker_prevents_pending_restart(config):
    dead_job(config)
    clock = FakeClock()
    launches = []
    daemon = Daemon(config, date(2026, 9, 30), Policy(),
                    process_probe=lambda *args: False,
                    launcher=lambda job: launches.append(job) or 12345,
                    clock=clock, reconcile=False)
    assert daemon.tick()
    assert daemon.state["status"] == "backoff"
    (config.data_dir / "daemon.stop").write_text("operator stopped supervision", encoding="utf-8")
    clock.value += 100
    assert daemon.tick() is False
    assert daemon.state["status"] == "stopped"
    assert not launches


FAKE_WORKER = textwrap.dedent("""\
    from datetime import datetime, timezone
    import json
    import os
    from pathlib import Path
    import sys
    import time
    from stock_ingest.runtime import StatusWriter

    job, mode, gate = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
    job.mkdir(parents=True, exist_ok=False)
    stamp = datetime.now(timezone.utc).isoformat()
    state = {"status": "running", "started_at": stamp,
             "collector_pid": os.getpid(), "supervisor_pid": os.getpid(),
             "command": ["test_fake_worker", "--end", "2026-09-30"]}
    writer = StatusWriter(job / "status.json")
    assert writer.save(state)
    with (job / "progress.jsonl").open("w", encoding="utf-8", buffering=1) as log:
        def emit(event, **fields):
            log.write(json.dumps({"event": event, **fields}) + "\\n")
            log.flush()
        emit("run_started", run_id="fake-only", symbols=1)
        if mode == "crash":
            os._exit(37)
        if mode == "gated":
            deadline = time.monotonic() + 15
            while not gate.exists():
                if time.monotonic() >= deadline:
                    os._exit(90)
                time.sleep(0.01)
        result = {"event": "run_finished", "status": "completed", "restartable": False,
                  "stop_reason": "completed", "processed": 1, "verified_rows": 1}
        log.write(json.dumps(result) + "\\n")
        log.flush()
        state.update(status="completed", exit_code=0, result=result)
        assert writer.save(state)
    """)


@pytest.fixture
def local_workers(tmp_path):
    script = tmp_path / "fake_worker.py"
    script.write_text(FAKE_WORKER, encoding="utf-8")
    gate = tmp_path / "release_workers"
    children = []
    jobs = []

    def factory(modes):
        def launch(job):
            index = len(jobs)
            assert index < len(modes), "Watchdog launched more workers than the test permits"
            # The real collector and its database are never imported or invoked.
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            child = subprocess.Popen([sys.executable, "-u", str(script), str(job), modes[index], str(gate)],
                                     cwd=tmp_path, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                     creationflags=flags)
            children.append(child)
            jobs.append(job)
            return child.pid
        return launch

    yield factory, jobs, children, gate
    # Release only our temporary workers; do not touch workspace processes.
    gate.touch()
    for child in children:
        child.wait(timeout=20)


def wait_until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError("Temporary watchdog/fake-worker test timed out")


@pytest.mark.skipif(sys.platform != "win32", reason="Uses the Windows PID identity probe")
def test_real_worker_crash_is_restarted_once_then_completion_stops(config, local_workers):
    factory, jobs, children, _ = local_workers
    policy = Policy(restart_delays=(0.03,), cooldown_seconds=0.1,
                    stable_reset_seconds=60, poll_seconds=0.01)
    daemon = Daemon(config, date(2026, 9, 30), policy,
                    launcher=factory(["crash", "completed"]), reconcile=False)

    def completed():
        keep_running = daemon.tick()
        return not keep_running

    wait_until(completed)
    assert daemon.state["status"] == "completed"
    assert daemon.state["restart_count"] == 1
    assert len(jobs) == 2
    assert children[0].wait(timeout=5) == 37
    assert children[1].wait(timeout=5) == 0
    assert daemon.tick() is False
    assert len(jobs) == 2


@pytest.mark.skipif(sys.platform != "win32", reason="Uses the Windows PID identity probe")
def test_recreated_daemon_adopts_live_worker_and_stop_does_not_kill_it(config, local_workers):
    factory, jobs, children, gate = local_workers
    launcher = factory(["gated"])
    policy = Policy(restart_delays=(0.03,), cooldown_seconds=0.1,
                    stable_reset_seconds=60, poll_seconds=0.01)
    original = Daemon(config, date(2026, 9, 30), policy, launcher=launcher, reconcile=False)
    assert original.tick()

    def is_alive():
        original.tick()
        return original.state["last_reason"] == "collector_alive"

    wait_until(is_alive)
    resumed = Daemon(config, date(2026, 9, 30), policy, launcher=launcher, reconcile=False)
    assert resumed.tick()
    assert resumed.state["last_reason"] == "collector_alive"
    assert len(jobs) == 1
    (config.data_dir / "daemon.stop").write_text("test stop", encoding="utf-8")
    assert resumed.tick() is False
    assert children[0].poll() is None
    gate.touch()
    assert children[0].wait(timeout=10) == 0
    assert len(jobs) == 1
