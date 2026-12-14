"""Runner failures must not interrupt the independently logged collection.

Every child here is a temporary local script; no database or market requests.
"""
from __future__ import annotations

import ctypes
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import textwrap
import time

import pytest


RUNNER_PATH = Path(__file__).resolve().parents[1] / "scripts" / "run_collection.py"


@pytest.fixture
def runner():
    spec = importlib.util.spec_from_file_location("runner_under_test", RUNNER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def wait_until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.025)
    raise AssertionError("Timed out waiting for the temporary test process")


def read_json_if_ready(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def fake_collector(tmp_path, *, gated=False, exit_code=0):
    script = tmp_path / "fake_collector.py"
    script.write_text(textwrap.dedent(f"""\
        import json
        import os
        from pathlib import Path
        import sys
        import time

        root = Path(__file__).parent
        (root / "child_identity.json").write_text(json.dumps({{"pid": os.getpid()}}))
        def emit(event, **fields):
            print(json.dumps({{"event": event, **fields}}), flush=True)
        emit("run_started", run_id="test-run", symbols=2)
        if {gated!r}:
            deadline = time.monotonic() + 30
            while not (root / "release-child").exists():
                if time.monotonic() > deadline:
                    raise SystemExit(90)
                time.sleep(0.025)
        for position in (1, 2):
            emit("security_checked", position=position, total=2,
                 symbol=f"sh.{{600000 + position}}", verified=3, errors=0)
            time.sleep(0.03)
        print("fake collector diagnostic", file=sys.stderr, flush=True)
        emit("run_finished", run_id="test-run",
             status={('completed' if exit_code == 0 else 'incomplete')!r},
             processed=2, skipped=0, verified_rows=6)
        (root / "child-finished").write_text("complete")
        raise SystemExit({exit_code})
        """), encoding="utf-8")
    return [sys.executable, "-u", str(script)]


def events_from(job_dir):
    return [json.loads(line) for line in (job_dir / "progress.jsonl").read_text(
        encoding="utf-8").splitlines() if line.strip()]


def test_user_stop_is_interrupted_in_persisted_runner_state(tmp_path, runner):
    job = tmp_path / "job"
    command = [sys.executable, "-c",
               'print(\'{"event":"interrupted","restartable":false,"stop_reason":"user_interrupted"}\'); raise SystemExit(130)']
    assert runner.run_job(tmp_path, job, command, poll_seconds=0.02) == 130
    state = read_json_if_ready(job / "status.json")
    assert state["status"] == "interrupted"
    assert state["exit_code"] == 130
    assert state["finished_at"]


def test_status_writer_recovers_from_temporary_replace_denial(tmp_path, runner, monkeypatch):
    status_path = tmp_path / "status.json"
    status_path.write_text('{"status":"starting"}', encoding="utf-8")
    original_replace = Path.replace
    replacements = []

    def temporarily_denied(path, target):
        if Path(target) == status_path:
            replacements.append(path)
            if len(replacements) == 1:
                assert read_json_if_ready(status_path) == {"status": "starting"}
                raise PermissionError(13, "temporary test read handle")
        return original_replace(path, target)

    monkeypatch.setattr(Path, "replace", temporarily_denied)
    state = {"status": "running", "label": "行情采集"}
    assert runner.StatusWriter(status_path).save(state) is True
    assert 2 <= len(replacements) <= 20, "Retries must be bounded"
    saved = read_json_if_ready(status_path)
    assert saved["status"] == "running"
    assert saved["label"] == "行情采集"
    assert all(path != status_path for path in replacements), "Replace from a temporary file"


def test_partial_json_event_is_retried_whole_on_next_poll(tmp_path, runner):
    path = tmp_path / "progress.jsonl"
    event = {"event": "run_started", "run_id": "测试任务", "symbols": 2}
    payload = (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")
    # Split inside a multibyte character as well as before the JSON line ends.
    split = payload.index("测".encode("utf-8")) + 1
    state = {}
    with path.open("wb", buffering=0) as writer, path.open("rb") as reader:
        writer.write(payload[:split])
        assert runner.read_events(reader, state) is False
        assert reader.tell() == 0
        assert state == {}
        writer.write(payload[split:])
        assert runner.read_events(reader, state) is True
        assert state["run_id"] == "测试任务"
        assert state["total_symbols"] == 2
        assert state["last_event"] == event
        assert runner.read_events(reader, state) is False
        assert reader.tell() == len(payload)


@pytest.mark.parametrize("result_status, expected", [
    (None, "failed"), ("incomplete", "failed"), ("completed", "completed")])
def test_zero_exit_needs_completed_result_to_claim_completion(tmp_path, runner, result_status, expected):
    events = [{"event": "run_started", "run_id": "test-zero-exit", "symbols": 1}]
    if result_status is not None:
        events.append({"event": "run_finished", "status": result_status})
    code = "import json; events=json.loads(" + repr(json.dumps(events)) + "); " \
           "[print(json.dumps(event), flush=True) for event in events]"
    job_dir = tmp_path / "job"
    assert runner.run_job(tmp_path, job_dir, [sys.executable, "-u", "-c", code],
                          poll_seconds=0.02) == 0
    state = read_json_if_ready(job_dir / "status.json")
    assert state["exit_code"] == 0
    assert state["status"] == expected
    assert state["finished_at"]


@pytest.mark.parametrize("failure_operation", ["write_text", "replace"])
def test_permanent_status_io_failure_does_not_break_child_and_later_recovers(
        tmp_path, runner, monkeypatch, failure_operation):
    command = fake_collector(tmp_path, exit_code=2)
    job_dir = tmp_path / "job"
    status_path = job_dir / "status.json"
    original_io = getattr(Path, failure_operation)
    original_save = runner.StatusWriter.save
    original_popen = subprocess.Popen
    saves = []
    children = []
    failures = []

    def denied(path, *args, **kwargs):
        targeted = (Path(args[0]) == status_path if failure_operation == "replace"
                    else path.parent == job_dir and path.name != "progress.jsonl")
        if targeted:
            failures.append(path)
            raise PermissionError(13, "persistent test status lock")
        return original_io(path, *args, **kwargs)

    def record_save(writer, state):
        saves.append((writer, state))
        return original_save(writer, state)

    def checked_popen(*args, **kwargs):
        assert kwargs.get("stdout") != subprocess.PIPE
        assert kwargs.get("stderr") != subprocess.PIPE
        assert hasattr(kwargs.get("stdout"), "fileno"), "Child stdout must go directly to disk"
        assert hasattr(kwargs.get("stderr"), "fileno"), "Child stderr must go directly to disk"
        process = original_popen(*args, **kwargs)
        children.append(process)
        return process

    try:
        with monkeypatch.context() as patch:
            patch.setattr(Path, failure_operation, denied)
            patch.setattr(runner.StatusWriter, "save", record_save)
            patch.setattr(runner.subprocess, "Popen", checked_popen)
            assert runner.run_job(tmp_path, job_dir, command, poll_seconds=0.02) == 2
        assert failures
        assert children and all(child.poll() == 2 for child in children)
        assert (tmp_path / "child-finished").read_text() == "complete"
        events = events_from(job_dir)
        assert [event["event"] for event in events] == [
            "run_started", "security_checked", "security_checked", "run_finished"]
        assert "fake collector diagnostic" in (job_dir / "stderr.log").read_text()
        writer, state = saves[-1]
        assert state["status_write_failures"] > 0
        assert state["exit_code"] == 2
        assert writer.save(state) is True, "A later save must recover without restarting the child"
        saved = read_json_if_ready(status_path)
        assert saved["run_id"] == "test-run"
        assert saved["total_symbols"] == 2
        assert saved["last_progress"]["position"] == 2
        assert saved["result"]["status"] == "incomplete"
        assert saved["exit_code"] == 2
        assert saved["finished_at"]
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=10)


class WindowsChildHandle:
    """Pin only this test's child identity before terminating its parent."""

    def __init__(self, pid):
        from ctypes import wintypes
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        self.kernel.OpenProcess.restype = wintypes.HANDLE
        self.kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        self.kernel.WaitForSingleObject.restype = wintypes.DWORD
        self.kernel.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
        self.kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        self.kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        self.handle = self.kernel.OpenProcess(0x100000 | 0x1000 | 0x0001, False, pid)
        assert self.handle, f"Cannot open temporary child handle: {ctypes.get_last_error()}"

    def exited(self):
        return self.kernel.WaitForSingleObject(self.handle, 0) == 0

    def exit_code(self):
        from ctypes import wintypes
        value = wintypes.DWORD()
        assert self.kernel.GetExitCodeProcess(self.handle, ctypes.byref(value))
        return value.value

    def terminate(self):
        assert self.kernel.TerminateProcess(self.handle, 99)
        assert self.kernel.WaitForSingleObject(self.handle, 10000) == 0

    def close(self):
        if not self.exited():
            self.terminate()
        self.kernel.CloseHandle(self.handle)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows process handle regression")
def test_child_finishes_after_its_runner_is_terminated(tmp_path):
    command = fake_collector(tmp_path, gated=True)
    job_dir = tmp_path / "job"
    outer_code = textwrap.dedent("""\
        import importlib.util
        import json
        from pathlib import Path
        import sys
        spec = importlib.util.spec_from_file_location("runner_under_test", sys.argv[1])
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        raise SystemExit(runner.run_job(Path(sys.argv[2]), Path(sys.argv[3]),
                                       json.loads(sys.argv[4]), poll_seconds=0.02))
        """)
    child_handle = None
    runner_handle = None
    outer = None
    with (tmp_path / "outer-stdout.log").open("wb") as out, \
            (tmp_path / "outer-stderr.log").open("wb") as errors:
        try:
            outer = subprocess.Popen(
                [sys.executable, "-u", "-c", outer_code, str(RUNNER_PATH), str(tmp_path),
                 str(job_dir), json.dumps(command)],
                cwd=tmp_path, stdout=out, stderr=errors,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            identity = wait_until(lambda: read_json_if_ready(tmp_path / "child_identity.json"))
            child_handle = WindowsChildHandle(identity["pid"])
            status = wait_until(lambda: (
                state if (state := read_json_if_ready(job_dir / "status.json"))
                and state.get("collector_pid") else None))
            # A Windows venv launcher has its own PID. The state identifies
            # the real supervisor; the temporary fake script identifies itself.
            assert status["collector_pid"] > 0
            runner_handle = WindowsChildHandle(status["supervisor_pid"])
            assert outer.poll() is None
            assert not child_handle.exited()
            runner_handle.terminate()
            outer.wait(timeout=10)
            assert not child_handle.exited(), "Stopping the runner must leave its collector alive"
            (tmp_path / "release-child").write_text("continue", encoding="utf-8")
            wait_until(lambda: (tmp_path / "child-finished").exists())
            wait_until(child_handle.exited)
            assert child_handle.exit_code() == 0
            events = events_from(job_dir)
            assert [event["event"] for event in events] == [
                "run_started", "security_checked", "security_checked", "run_finished"]
            assert events[-1]["status"] == "completed"
            assert "fake collector diagnostic" in (job_dir / "stderr.log").read_text()
        finally:
            if child_handle is not None:
                child_handle.close()
            if runner_handle is not None:
                runner_handle.close()
            if outer is not None and outer.poll() is None:
                outer.terminate()
                outer.wait(timeout=10)
