"""Bound monitor memory and work while preserving full-log progress semantics."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import threading
import weakref

import pytest

from stock_ingest import monitor


def test_streamed_qfq_reports_keep_full_counts_but_only_recent_event_objects(tmp_path, monkeypatch):
    job = tmp_path / "data" / "runs" / "current"
    job.mkdir(parents=True)
    (tmp_path / "data" / "current-collection.json").write_text(
        json.dumps({"job_dir": str(job)}), encoding="utf-8")
    now = datetime.now(timezone.utc)
    (job / "status.json").write_text(json.dumps({
        "status": "running", "started_at": now.isoformat(), "updated_at": now.isoformat(),
        "collector_pid": 1, "supervisor_pid": 2, "total_symbols": 200,
    }), encoding="utf-8")
    with (job / "progress.jsonl").open("w", encoding="utf-8") as stream:
        for position in range(1, 201):
            stream.write(json.dumps({
                "event": "security_checked", "position": position, "total": 200,
                "symbol": f"sh.{600000 + position}", "verified": 86, "errors": 0,
                "validation_errors": 3 if position % 4 == 0 else 0, "warnings": 1,
                "deferred": position % 4 == 0,
                "qfq": {"verified_rows": 86, "errors": 0, "warnings": 2,
                        "report": {"field_checks": {str(day): {"sources": ["a", "b"]}
                                                    for day in range(86)}}},
            }) + "\n")
        stream.write('{"event":')  # The existing partial-line warning must survive.

    class Event(dict):
        pass

    original_loads = json.loads
    live = weakref.WeakValueDictionary()
    peak = decoded = 0

    def tracked_loads(*args, **kwargs):
        nonlocal peak, decoded
        value = original_loads(*args, **kwargs)
        if isinstance(value, dict) and value.get("event") == "security_checked":
            value = Event(value)
            decoded += 1
            live[decoded] = value
            peak = max(peak, len(live))
        return value

    monkeypatch.setattr(monitor.json, "loads", tracked_loads)
    snapshot = monitor.read_snapshot(tmp_path, now=now, process_probe=lambda *_: True)
    assert decoded == 200, "Do not truncate or skip old log records to save memory."
    assert peak <= 14, "Old per-day qfq reports must not accumulate during parsing."
    progress = snapshot["progress"]
    assert progress["position"] == progress["processed"] == 200
    assert progress["verified_rows"] == 17200
    assert progress["warnings"] == 200
    assert progress["validation_errors"] == progress["deferred_errors"] == 150
    assert progress["symbols_with_errors"] == 50
    assert len(progress["deferred_symbols"]) == 50
    assert progress["qfq"] == {"verified_rows": 17200, "errors": 0, "warnings": 400}
    assert [record["position"] for record in snapshot["recent"]] == list(range(200, 188, -1))
    assert any("1 行" in notice for notice in snapshot["notices"])
    for _ in range(10):
        repeated = monitor.read_snapshot(tmp_path, now=now, process_probe=lambda *_: True)
        assert repeated["progress"] == progress
    assert decoded == 200, "Unchanged refreshes must decode zero old log events."


def event_line(position, **extra):
    return (json.dumps({"event": "security_checked", "position": position,
                        "symbol": f"sh.{600000 + position}", "verified": 2,
                        "qfq": {"verified_rows": 2, "errors": 0, "warnings": 0},
                        **extra}, ensure_ascii=False) + "\n").encode("utf-8")


@pytest.fixture
def journal(tmp_path):
    with monitor._log_lock:
        monitor._log_cache.clear()
    path = tmp_path / "progress.jsonl"
    yield path
    with monitor._log_lock:
        monitor._log_cache.clear()


def test_incremental_append_parses_each_complete_event_once_and_detaches_snapshots(journal, monkeypatch):
    journal.write_bytes(event_line(1) + event_line(2))
    original = monitor.json.loads
    decoded = []

    def loads(value, **kwargs):
        event = original(value, **kwargs)
        decoded.append(event["position"])
        return event

    monkeypatch.setattr(monitor.json, "loads", loads)
    first, _, invalid = monitor._read_log_progress(journal)
    assert invalid == 0
    for _ in range(10):
        assert monitor._read_log_progress(journal)[0].check_count == 2
    assert decoded == [1, 2]
    with journal.open("ab") as stream:
        stream.write(event_line(3))
    current, _, invalid = monitor._read_log_progress(journal)
    assert decoded == [1, 2, 3]
    assert current.check_count == 3 and current.verified_rows == 6 and invalid == 0
    assert first.check_count == 2 and first.qfq["verified_rows"] == 4
    current.recent[-1]["qfq"]["verified_rows"] = 999
    assert monitor._read_log_progress(journal)[0].recent[-1]["qfq"]["verified_rows"] == 2


def test_partial_utf8_tail_waits_for_newline_then_counts_once(journal):
    second = event_line(2, name="行情")
    split = second.index("行".encode("utf-8")) + 1
    journal.write_bytes(b"\xef\xbb\xbf" + event_line(1) + second[:split])
    log, _, invalid = monitor._read_log_progress(journal)
    assert log.check_count == 1 and invalid == 1
    assert monitor._read_log_progress(journal)[2] == 1
    with journal.open("ab") as stream:
        stream.write(second[split:-1])
    assert monitor._read_log_progress(journal)[0].check_count == 1
    with journal.open("ab") as stream:
        stream.write(b"\n")
    log, _, invalid = monitor._read_log_progress(journal)
    assert log.check_count == 2 and invalid == 0
    assert monitor._read_log_progress(journal)[0].check_count == 2


def test_invalid_completed_lines_are_not_counted_twice(journal):
    journal.write_bytes(event_line(1) + b"not json\n[]\n\xff\n\n" + b'{"event":')
    assert monitor._read_log_progress(journal)[2] == 4
    with journal.open("ab") as stream:
        stream.write(b'"ignored"}\n' + event_line(2))
    log, _, invalid = monitor._read_log_progress(journal)
    assert log.check_count == 2 and invalid == 3
    assert monitor._read_log_progress(journal)[2] == 3


@pytest.mark.parametrize("replacement", ["truncate", "same_size_replace", "same_size_rewrite", "regrow"])
def test_replaced_or_rewritten_journal_resets_counters(journal, replacement):
    journal.write_bytes(event_line(1) + event_line(2))
    initial = journal.stat()
    assert monitor._read_log_progress(journal)[0].check_count == 2
    replacement_bytes = event_line(3)
    if replacement != "truncate":
        replacement_bytes += event_line(4)
    if replacement == "regrow":
        replacement_bytes += event_line(5)
    if replacement == "same_size_replace":
        sibling = journal.with_suffix(".new")
        sibling.write_bytes(replacement_bytes)
        os.utime(sibling, ns=(initial.st_atime_ns, initial.st_mtime_ns))
        sibling.replace(journal)
    else:
        journal.write_bytes(replacement_bytes)
        # Including equal size and restored mtime exercises the bounded guards
        # on Windows, where ctime is creation time rather than change time.
        os.utime(journal, ns=(initial.st_atime_ns, initial.st_mtime_ns))
    log, _, invalid = monitor._read_log_progress(journal)
    expected = {"truncate": [3], "same_size_replace": [3, 4],
                "same_size_rewrite": [3, 4], "regrow": [3, 4, 5]}[replacement]
    assert [event["position"] for event in log.recent] == expected
    assert log.check_count == len(expected) and invalid == 0


def test_io_failure_evicts_cached_success_and_next_read_rebuilds(journal, monkeypatch):
    journal.write_bytes(event_line(1))
    monitor._read_log_progress(journal)
    original = Path.open

    def fail(path, *args, **kwargs):
        if path == journal:
            raise PermissionError("temporary sharing failure")
        return original(path, *args, **kwargs)

    with monkeypatch.context() as patcher:
        patcher.setattr(Path, "open", fail)
        with pytest.raises(PermissionError):
            monitor._read_log_progress(journal)
    assert journal.resolve() not in monitor._log_cache
    with journal.open("ab") as stream:
        stream.write(event_line(2))
    assert monitor._read_log_progress(journal)[0].check_count == 2


def test_read_failure_after_an_appended_event_does_not_leave_partial_counters(journal, monkeypatch):
    journal.write_bytes(event_line(1))
    previous, _, _ = monitor._read_log_progress(journal)
    with journal.open("ab") as stream:
        stream.write(event_line(2) + event_line(3))
    original = Path.open

    class FailingReader:
        def __init__(self, stream):
            self.stream, self.calls = stream, 0
        def __getattr__(self, name): return getattr(self.stream, name)
        def __enter__(self): return self
        def __exit__(self, *args): return self.stream.__exit__(*args)
        def readline(self, size):
            self.calls += 1
            if self.calls == 2:
                raise OSError("read interrupted")
            return self.stream.readline(size)

    def fail(path, *args, **kwargs):
        stream = original(path, *args, **kwargs)
        return FailingReader(stream) if path == journal else stream

    with monkeypatch.context() as patcher:
        patcher.setattr(Path, "open", fail)
        with pytest.raises(OSError):
            monitor._read_log_progress(journal)
    assert previous.check_count == 1
    assert journal.resolve() not in monitor._log_cache
    assert monitor._read_log_progress(journal)[0].check_count == 3


def test_malformed_event_fields_do_not_leave_half_applied_cached_counts(journal):
    journal.write_bytes(event_line(1))
    monitor._read_log_progress(journal)
    with journal.open("ab") as stream:
        stream.write(event_line(2, verified=None))
    with pytest.raises(TypeError):
        monitor._read_log_progress(journal)
    assert journal.resolve() not in monitor._log_cache
    journal.write_bytes(event_line(1) + event_line(2))
    assert monitor._read_log_progress(journal)[0].verified_rows == 4


def test_new_jobs_use_bounded_lru_and_evicted_jobs_can_be_rebuilt(journal):
    journal.write_bytes(event_line(1))
    monitor._read_log_progress(journal)
    for index in range(monitor._LOG_CACHE_LIMIT):
        other = journal.with_name(f"job-{index}.jsonl")
        other.write_bytes(event_line(index + 2))
        assert monitor._read_log_progress(other)[0].check_count == 1
    assert len(monitor._log_cache) == monitor._LOG_CACHE_LIMIT
    assert journal.resolve() not in monitor._log_cache
    assert monitor._read_log_progress(journal)[0].check_count == 1
    assert len(monitor._log_cache) == monitor._LOG_CACHE_LIMIT


def test_concurrent_log_snapshots_do_not_duplicate_appended_counts(journal, monkeypatch):
    journal.write_bytes(event_line(1))
    monitor._read_log_progress(journal)
    with journal.open("ab") as stream:
        stream.write(event_line(2))
    original = monitor.json.loads
    parsed = []

    def loads(value, **kwargs):
        event = original(value, **kwargs)
        parsed.append(event["position"])
        return event

    monkeypatch.setattr(monitor.json, "loads", loads)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: monitor._read_log_progress(journal)[0], range(12)))
    assert all(log.check_count == 2 and log.verified_rows == 4 for log in results)
    assert parsed == [2]


def test_snapshot_cache_coalesces_before_reader_and_serves_completed_result(tmp_path, monkeypatch):
    entered, finish = threading.Event(), threading.Event()
    calls = []

    def slow_reader(*args, **kwargs):
        calls.append(1)
        entered.set()
        assert finish.wait(15)
        return {"state": "running", "observed_at": "2026-10-02T10:00:00+00:00"}

    monkeypatch.setattr(monitor, "read_snapshot", slow_reader)
    cache = monitor._StatusCache(tmp_path, 120)
    with ThreadPoolExecutor(max_workers=1) as pool:
        initial = pool.submit(cache.get)
        try:
            assert entered.wait(10)
            for _ in range(30):
                busy, code = cache.get()
                assert code == 503 and busy["stale"] is True
            assert len(calls) == 1
        finally:
            finish.set()
        payload, code = initial.result(timeout=10)
    assert code == 200 and payload["snapshot_cached"] is False
    cached, code = cache.get()
    assert code == 200 and cached["snapshot_cached"] is True
    assert cached["observed_at"] == payload["observed_at"]
    assert len(calls) == 1


def test_failed_refresh_is_not_relabelled_cached_success_and_recovers(tmp_path, monkeypatch):
    clock = [100.0]
    fail = [False]
    calls = []

    def reader(*args, **kwargs):
        calls.append(1)
        if fail[0]:
            raise RuntimeError("private database credentials")
        return {"state": "running", "progress": {"position": len(calls)}}

    monkeypatch.setattr(monitor, "read_snapshot", reader)
    monkeypatch.setattr(monitor.time, "monotonic", lambda: clock[0])
    cache = monitor._StatusCache(tmp_path, 120)
    assert cache.get()[1] == 200
    clock[0] += 4
    fail[0] = True
    payload, code = cache.get()
    assert code == 503 and payload["stale"] is True
    assert "private" not in json.dumps(payload)
    assert "progress" not in payload
    assert cache.get()[1] == 503
    assert len(calls) == 2, "Cache the explicit failure briefly, not a stale success."
    clock[0] += 4
    fail[0] = False
    recovered, code = cache.get()
    assert code == 200 and recovered["progress"]["position"] == 3


def test_reported_file_failure_is_http_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "read_snapshot", lambda *a, **kw: {
        "state": "unavailable", "error": "采集状态文件暂不可用", "notices": [],
    })
    payload, code = monitor._StatusCache(tmp_path, 120).get()
    assert code == 503 and payload["stale"] is True


def test_health_stays_available_while_status_reader_is_busy(tmp_path, monkeypatch):
    entered, finish = threading.Event(), threading.Event()
    calls = []

    def reader(*args, **kwargs):
        calls.append(1)
        entered.set()
        assert finish.wait(15)
        return {"state": "running"}

    monkeypatch.setattr(monitor, "read_snapshot", reader)
    server = monitor.make_server(tmp_path, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def request(path):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            connection.request("GET", path)
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            active = pool.submit(request, "/api/status")
            try:
                assert entered.wait(10)
                code, health = request("/api/health")
                assert code == 200 and health["read_only"] is True
                assert "root" not in health
                assert health["service"] == "stock-ingest-monitor"
                assert len(health["root_id"]) == 64
                code, busy = request("/api/status")
                assert code == 503 and busy["stale"] is True
                assert len(calls) == 1
            finally:
                finish.set()
            assert active.result(timeout=10)[0] == 200
    finally:
        finish.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_monitor_rejects_second_listener_on_same_port(tmp_path):
    import pytest

    with monitor.make_server(tmp_path, port=0) as first:
        with pytest.raises(OSError):
            monitor.make_server(tmp_path, port=first.server_port)
