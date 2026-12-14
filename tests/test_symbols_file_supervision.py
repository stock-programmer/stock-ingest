"""Large retries stay exact without exceeding Windows process command limits."""
from datetime import date, datetime, timezone
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy
from stock_ingest import daemon as daemon_module, monitor
from stock_ingest.runtime import command_selection, read_symbols_file, run_job, write_symbols_file
from test_monitor_overall import NOW, workspace, reader


SYMBOLS = [f"sh.{600000 + index:06d}" for index in range(5224)]
STAMP = datetime(2026, 10, 2, 6, tzinfo=timezone.utc)
END = date(2026, 10, 1)


def make_daemon(tmp_path):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    daemon = Daemon(config, None, Policy(), follow_latest=True, clock=lambda: STAMP.timestamp(),
                    process_probe=lambda *_: False, reconcile=False)
    daemon.state.update(scope_retry_end=str(END), scope_retry_count=0, retry_symbols=SYMBOLS.copy(),
                        scope_full_run_seen=True, next_restart_at=STAMP.isoformat())
    return daemon


def test_5224_symbol_retry_is_exact_and_os_command_stays_short(tmp_path, monkeypatch):
    daemon = make_daemon(tmp_path / "workspace with spaces")
    calls = []

    def popen(command, **kwargs):
        calls.append(command)
        assert "--symbols" not in command
        assert len(subprocess.list2cmdline(command)) < 3000
        path = Path(command[command.index("--symbols-file") + 1])
        assert path.is_absolute() and path.parent.name.startswith("auto-")
        assert read_symbols_file(path) == SYMBOLS
        assert not path.with_suffix(".tmp").exists()
        return SimpleNamespace(pid=999)

    monkeypatch.setattr(daemon_module.subprocess, "Popen", popen)
    assert daemon.launch()
    assert len(calls) == 1
    pointer = json.loads((daemon.data / "current-collection.json").read_text())
    assert pointer["symbols"] == SYMBOLS
    assert pointer["scope_retry_count"] == 1
    assert daemon.state["scope_retry_count"] == 1


def test_symbols_file_is_atomically_replaced_after_fsync(tmp_path, monkeypatch):
    path = tmp_path / "symbols.json"
    previous = ["sz.000001"]
    path.write_text(json.dumps(previous), encoding="utf-8")
    replace = Path.replace
    calls = []

    def tracked(source, destination):
        assert read_symbols_file(path) == previous
        assert read_symbols_file(source) == SYMBOLS
        calls.append((source, destination))
        return replace(source, destination)

    monkeypatch.setattr(Path, "replace", tracked)
    write_symbols_file(path, SYMBOLS)
    assert read_symbols_file(path) == SYMBOLS
    assert calls == [(path.with_suffix(".tmp"), path)]


def test_runner_passes_file_path_without_reexpanding_symbols(tmp_path, monkeypatch):
    location = Path(__file__).resolve().parents[1] / "scripts" / "run_collection.py"
    spec = importlib.util.spec_from_file_location("symbols_runner", location)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    job = tmp_path / "prepared job"
    job.mkdir()
    path = job / "symbols.json"
    write_symbols_file(path, SYMBOLS)
    calls = []
    monkeypatch.setattr(runner, "run_job", lambda root, directory, command, **kwargs:
                        calls.append((command, kwargs)) or 0)
    monkeypatch.setattr(sys, "argv", [str(location), "--job-dir", str(job), "--end", str(END),
                                     "--symbols-file", str(path)])
    assert runner.main() == 0
    command, options = calls[0]
    assert "--symbols" not in command
    assert command[command.index("--symbols-file") + 1] == str(path.resolve())
    assert options["symbols_file"] == path
    assert len(subprocess.list2cmdline(command)) < 3000


def test_real_child_receives_all_5224_symbols_from_prepared_job(tmp_path):
    job = tmp_path / "prepared job"
    job.mkdir()
    path = job / "symbols.json"
    write_symbols_file(path, SYMBOLS)
    script = tmp_path / "child.py"
    script.write_text("""import json, pathlib, sys
symbols = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8'))
print(json.dumps({'event':'run_started','run_id':'large-retry','symbols':len(symbols), 'selection':'subset'}), flush=True)
print(json.dumps({'event':'run_finished','status':'completed','processed':len(symbols), 'symbols_requested':symbols}), flush=True)
""", encoding="utf-8")
    command = [sys.executable, "-u", str(script), "--symbols-file", str(path)]
    assert run_job(tmp_path, job, command, symbols_file=path, poll_seconds=0.01) == 0
    state = json.loads((job / "status.json").read_text())
    assert state["status"] == "completed"
    assert state["total_symbols"] == 5224
    assert state["result"]["symbols_requested"] == SYMBOLS


def test_prepared_job_never_overwrites_existing_logs(tmp_path):
    job = tmp_path / "existing"
    job.mkdir()
    path = job / "symbols.json"
    write_symbols_file(path, SYMBOLS)
    log = job / "progress.jsonl"
    log.write_text("old evidence", encoding="utf-8")
    with pytest.raises(FileExistsError):
        run_job(tmp_path, job, ["must-not-launch"], symbols_file=path)
    assert log.read_text() == "old evidence"


def test_popen_failure_refunds_only_failed_launch_and_blocks_retry_loop(tmp_path, monkeypatch):
    daemon = make_daemon(tmp_path)
    daemon.state["scope_retry_count"] = 1
    calls = []

    def fail(*args, **kwargs):
        calls.append(args)
        raise OSError(206, "The filename or extension is too long")

    monkeypatch.setattr(daemon_module.subprocess, "Popen", fail)
    assert daemon.launch() is False
    assert daemon.state["status"] == "blocked"
    assert daemon.state["last_reason"] == "collector_launch_failed"
    assert daemon.state["scope_retry_count"] == 1
    assert daemon.state["retry_symbols"] == SYMBOLS
    pointer = json.loads((daemon.data / "current-collection.json").read_text())
    saved = json.loads((daemon.data / "daemon-state.json").read_text())
    assert pointer["launch_failed"] is True
    assert pointer["scope_retry_count"] == saved["scope_retry_count"] == 1
    assert pointer["symbols"] == SYMBOLS
    assert daemon.tick() is False
    assert len(calls) == 1


@pytest.mark.parametrize("inline", [False, True])
def test_file_subset_crash_before_first_event_preserves_selection(tmp_path, inline):
    daemon = make_daemon(tmp_path)
    daemon.state.update(retry_symbols=None, last_retry_symbols=None, next_restart_at=None)
    job = daemon.data / "runs" / "crashed"
    job.mkdir(parents=True)
    path = job / "symbols.json"
    write_symbols_file(path, SYMBOLS)
    command = ["python", "collect", "--end", str(END)]
    command.extend([f"--symbols-file={path}"] if inline else ["--symbols-file", str(path)])
    state = {"command": command, "exit_code": 1}
    assert daemon.handle_finished_job(job, state, str(END), {})
    assert daemon.state["status"] == "backoff"
    assert daemon.state["retry_symbols"] == SYMBOLS
    assert not daemon.state["policy_refresh_required"]


def test_missing_file_subset_crash_never_expands_to_full_market(tmp_path):
    daemon = make_daemon(tmp_path)
    daemon.state.update(retry_symbols=None, last_retry_symbols=None, next_restart_at=None)
    job = daemon.data / "runs" / "missing"
    state = {"command": ["python", "collect", "--symbols-file", str(job / "symbols.json")], "exit_code": 1}
    assert daemon.handle_finished_job(job, state, str(END), {})
    assert daemon.state["status"] == "idle"
    assert daemon.state["last_reason"] == "retry_scope_unavailable"
    assert daemon.state["retry_symbols"] is None


def test_monitor_recognizes_file_subset_without_run_started(tmp_path):
    root = workspace(tmp_path, starting=True)
    path = root / "data" / "runs" / "current" / "status.json"
    state = json.loads(path.read_text())
    state["command"] = ["python", "collect", "--symbols-file", str(path.parent / "symbols.json")]
    path.write_text(json.dumps(state), encoding="utf-8")
    factory, _ = reader()
    assert monitor.read_snapshot(root, now=NOW, database_factory=factory)["selection"] == "subset"


def test_legacy_command_selection_is_preserved():
    assert command_selection(["python", "--symbols", "sh.600001,sz.000001"]) == (
        True, ["sh.600001", "sz.000001"])
