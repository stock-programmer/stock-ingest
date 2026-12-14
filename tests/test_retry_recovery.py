"""Recovery boundaries use real daemon decisions and temporary, fake jobs."""
from datetime import date, datetime
import json

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy


END = "2026-10-01"
TARGETS = ["sh.600012"]
STARTED = "2026-10-02T10:00:00+08:00"


class Clock:
    def __init__(self):
        self.value = datetime.fromisoformat("2026-10-02T11:00:00+08:00").timestamp()

    def __call__(self):
        return self.value


@pytest.fixture
def environment(tmp_path):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    clock = Clock()
    launches = []

    def make_daemon():
        daemon = Daemon(config, None, Policy(scope_retry_limit=2), clock=clock,
                        follow_latest=True, process_probe=lambda *_: False, reconcile=False)

        def launch(job):
            selected = daemon.state.get("retry_symbols")
            launches.append({"job": job, "symbols": list(selected) if selected is not None else None})
            return 999

        daemon.launcher = launch
        return daemon

    return make_daemon, clock, launches


def write_job(daemon, *, result=None, events=(), symbols=TARGETS, count=1,
              command_scope=True, pointer_scope=True, malformed_line=False):
    job = daemon.data / "runs" / "interrupted-save"
    job.mkdir(parents=True)
    command = ["python", "collect", "--end", END]
    if command_scope and symbols is not None:
        command.extend(["--symbols", ",".join(symbols)])
    state = {
        "status": "failed", "started_at": STARTED, "collector_pid": 101,
        "supervisor_pid": 102, "exit_code": 2, "command": command,
    }
    journal = list(events)
    if result is not None:
        state["result"] = {"event": "run_finished", **result}
        state["status"] = result.get("status", "failed")
        state["exit_code"] = 0 if state["status"] == "completed" else 2
        journal.append(state["result"])
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    log = "".join(json.dumps(event) + "\n" for event in journal)
    if malformed_line:
        log = '{"event":"security_checked",broken}\n' + log
    (job / "progress.jsonl").write_text(log, encoding="utf-8")
    pointer = {
        "job_dir": str(job), "status_file": str(job / "status.json"),
        "started_at": STARTED, "end_date": END, "scope_retry_count": count,
    }
    if pointer_scope:
        pointer["symbols"] = symbols
    (daemon.data / "current-collection.json").write_text(json.dumps(pointer), encoding="utf-8")
    return job


@pytest.mark.parametrize("command_scope,pointer_scope", [(True, False), (False, True)])
def test_crash_before_final_daemon_save_retains_selected_retry_on_reload(
        environment, command_scope, pointer_scope):
    make_daemon, clock, launches = environment
    original = make_daemon()
    # Budget and launch intent reached disk, but the old runner crashed before
    # the last_retry_symbols save. Its selected child also exited without a result.
    original.save(scope_retry_end=END, scope_retry_count=1,
                  retry_symbols=TARGETS, last_retry_symbols=None)
    write_job(original, command_scope=command_scope, pointer_scope=pointer_scope)

    recovered = make_daemon()
    assert recovered.tick()
    clock.value += 11
    assert recovered.tick()

    assert len(launches) == 1
    assert launches[0]["symbols"] == TARGETS
    assert recovered.state["scope_retry_count"] == 2


def test_completed_subset_without_known_full_scope_does_not_complete_market(environment):
    make_daemon, _, launches = environment
    daemon = make_daemon()
    write_job(daemon, result={
        "status": "completed", "restartable": False,
        "retry_symbols": [], "review_symbols": [],
        "symbols_requested": TARGETS, "processed": 1, "skipped": 0, "unprocessed": 0,
    }, events=[{
        "event": "run_started", "symbols": 1,
        "symbols_requested": TARGETS, "selection": "subset",
    }])

    assert daemon.tick()

    assert daemon.state["status"] == "idle"
    assert daemon.state["last_scope_status"] == "needs_review"
    assert daemon.state["last_scope_status"] != "completed"
    assert not launches


def test_surviving_pointer_count_requires_cooldown_when_daemon_state_is_lost(environment):
    make_daemon, clock, launches = environment
    original = make_daemon()
    # No daemon-state.json exists; the collection intent is still authoritative
    # evidence that both quick supplements have already been launched.
    assert not (original.data / "daemon-state.json").exists()
    write_job(original, count=2, result={
        "status": "incomplete", "restartable": True,
        "retry_symbols": TARGETS, "review_symbols": [],
        "processed": 1, "skipped": 0, "unprocessed": 0,
    })

    recovered = make_daemon()
    assert recovered.tick()
    clock.value += 11
    assert recovered.tick()

    assert not launches
    assert recovered.state["scope_retry_count"] == 2
    assert recovered.state["status"] == "cooldown"
    clock.value += 889
    assert recovered.tick()
    assert len(launches) == 1
    assert launches[0]["symbols"] == TARGETS
    assert recovered.state["scope_retry_count"] == 3


def test_incomplete_legacy_journal_cannot_hide_a_stock_requiring_review(environment):
    make_daemon, clock, launches = environment
    daemon = make_daemon()
    write_job(daemon, count=0, symbols=None, result={
        "status": "incomplete", "restartable": True, "processed": 2,
        "skipped": 0, "unprocessed": 0, "errors": 3, "source_failures": 1,
        "transient_source_failures": 1, "permanent_source_failures": 0,
    }, events=[
        {"event": "run_started", "symbols": 2, "selection": "all"},
        {"event": "security_checked", "symbol": TARGETS[0], "position": 1,
         "total": 2, "errors": 2, "failure_details": [{"attempts": [{
             "error": "SourceError: read timed out", "retryable": True,
         }]}]},
    ], malformed_line=True)

    assert daemon.tick()
    clock.value += 11
    assert daemon.tick()

    assert not launches
    assert daemon.state["status"] == "idle"
    assert daemon.state["last_scope_status"] == "needs_review"
