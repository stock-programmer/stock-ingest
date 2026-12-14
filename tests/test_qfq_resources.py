"""Compact QFQ progress keeps durable evidence and supervision decisions intact."""
from contextlib import contextmanager
from copy import deepcopy
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from stock_ingest import cli, qfq, runtime
from stock_ingest.daemon import _global_source_stop, decide_restart, retry_selection
from test_qfq import DAY, NEXT, SECURITY, SYMBOL, MemoryDB, batch, bar, collect
from test_qfq_collection import SH, qfq_result, run_collection


def test_verified_checkpoint_skip_uses_summary_without_full_report():
    db = MemoryDB()
    first, _ = collect(db)
    assert "field_checks" in first["report"]
    again, calls = collect(db)
    assert not calls and again["status"] == "SKIPPED"
    assert again["report"]["summary_only"]
    assert "field_checks" not in again["report"]
    assert "source_metadata" not in again["report"]
    assert again["report"]["report_ref"] == {"table": "qfq_checkpoint", "symbol": SYMBOL, "run_id": "run"}
    assert db.checkpoint["report"]["field_checks"]  # Durable evidence remains complete.


def test_legacy_summary_fallback_keeps_suspension_dependency_validation():
    db = MemoryDB()
    db.suspended.add(DAY)
    collect(db, [])
    db.checkpoint["report_summary"] = None
    again, calls = collect(db, [])
    assert again["status"] == "SKIPPED" and not calls
    db.suspended.clear()
    invalidated, calls = collect(db, [])
    assert invalidated["status"] == "PENDING" and calls


def test_report_archive_keeps_full_evidence_and_reference(tmp_path):
    db = MemoryDB()
    path = tmp_path / "reports" / "qfq" / "run" / f"{SYMBOL}.json"
    report = qfq._save_snapshot(db, SECURITY, [batch("tencent"), batch("eastmoney")],
                                [DAY], DAY, DAY, "run", [], report_path=path)
    assert json.loads(path.read_text(encoding="utf-8")) == report == db.checkpoint["report"]
    assert db.checkpoint["report_summary"]["report_ref"]["path"] == str(path.resolve())
    assert "field_checks" not in db.checkpoint["report_summary"]


def test_local_report_archive_failure_does_not_publish_or_change_old_checkpoint(tmp_path, monkeypatch):
    db = MemoryDB()
    collect(db)
    before = deepcopy((db.checkpoint, db.daily))
    def fail(*args):
        raise PermissionError("report archive denied")
    monkeypatch.setattr(qfq, "_durable_write", fail)
    with pytest.raises(PermissionError, match="archive denied"):
        qfq._save_snapshot(db, SECURITY, [batch("tencent", [bar(value="6")]), batch("eastmoney", [bar(value="6")])],
                           [DAY], DAY, DAY, "new-run", [], report_path=tmp_path / "report.json")
    assert (db.checkpoint, db.daily) == before


def large_event():
    failures = [{"source": "eastmoney", "price_basis": "qfq", "failure_scope": "source",
                 "attempts": [{"error": "timeout", "retryable": True, "http_status": 429,
                               "retry_after": "60", "stop_reason": "source_rate_limited"}]}]
    return {"event": "security_checked", "symbol": SYMBOL, "position": 1, "total": 2,
            "errors": 1, "validation_errors": 1, "deferred": False, "failure_details": failures,
            "qfq": {"status": "PENDING", "errors": 1, "retryable": True,
                    "stop_policy": {"restartable": True, "retry_after_seconds": 60},
                    "unresolved_source_failure": True, "failure_details": failures,
                    "report": {"symbol": SYMBOL, "status": "PENDING", "rule_version": qfq.QFQ_RULE_VERSION,
                               "report_ref": {"table": "qfq_checkpoint", "symbol": SYMBOL, "run_id": "run"},
                               "field_checks": {str(day): {"source_values": ["evidence" * 400]} for day in range(86)},
                               "source_metadata": {"provider": "metadata" * 2000},
                               "issues": [{"kind": "missing_session", "severity": "error", "detail": {"x": "evidence"}}]}}}


def test_compact_event_preserves_retry_stop_and_review_evidence():
    event = large_event()
    original = deepcopy(event)
    compact = runtime.compact_event(event)
    assert event == original
    assert len(json.dumps(compact)) < len(json.dumps(event)) / 50
    assert compact["failure_details"] == event["failure_details"]
    for key in ("errors", "retryable", "stop_policy", "unresolved_source_failure", "failure_details"):
        assert compact["qfq"][key] == event["qfq"][key]
    assert compact["qfq"]["report"]["issue_counts"] == {"missing_session": {"error": 1}}
    assert not _global_source_stop({}, [compact])
    legacy_result = {"event": "run_finished", "status": "incomplete", "processed": 1}
    assert retry_selection({}, [compact, legacy_result]) == [SYMBOL]
    assert decide_restart({}, [compact, legacy_result], 2).action == "restart"


def test_runtime_compacts_legacy_logs_but_preserves_full_final_retry_selection():
    event = large_event()
    finished = {"event": "run_finished", "status": "incomplete", "restartable": True,
                "retry_symbols": [SYMBOL], "review_symbols": ["sh.600004"], "symbols_requested": [SYMBOL, "sh.600004"]}
    state = {}
    stream = io.BytesIO((json.dumps(event) + "\n" + json.dumps(finished) + "\n").encode())
    assert runtime.read_events(stream, state)
    assert "field_checks" not in state["last_progress"]["qfq"]["report"]
    assert state["result"] == finished
    assert state["last_event"]["retry_symbols_count"] == 1 and "retry_symbols" not in state["last_event"]
    assert retry_selection(state, []) == [SYMBOL]


@pytest.mark.parametrize("status", ["PENDING", "SKIPPED"])
def test_collector_emits_compact_reports_without_changing_retry_or_skip(status, run_collection):
    result = qfq_result(status, retryable=status == "PENDING")
    result["report"] = large_event()["qfq"]["report"]
    result["report"]["status"] = status
    outcome = run_collection(current=[SH], qfq={SH: result})
    event = next(event for event in outcome.events if event["event"] in {"security_checked", "security_skipped"})
    assert "field_checks" not in event["qfq"]["report"]
    assert event["qfq"]["report"]["summary_only"]
    assert outcome.summary["retry_symbols"] == ([SH] if status == "PENDING" else [])
    assert outcome.code == (2 if status == "PENDING" else 0)


@pytest.mark.parametrize("failure", [False, True])
def test_cli_closes_database_on_status_success_and_failure(tmp_path, monkeypatch, failure):
    closed = []
    settings = SimpleNamespace(database_dsn="unused", amount_tolerance_cny=0)
    def report(*args):
        if failure:
            raise RuntimeError("summary failed")
        return {}
    database = SimpleNamespace(latest_summary=report, close=lambda: closed.append(True))
    monkeypatch.setattr(cli.Config, "load", lambda *_: settings)
    monkeypatch.setattr(cli, "Database", lambda *_a, **_k: database)
    assert cli.main(["status"]) == (2 if failure else 0)
    assert closed == [True]


def test_status_writer_coalesces_unchanged_polls_but_keeps_heartbeat_and_changes(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(runtime.time, "monotonic", lambda: clock[0])
    writes = []
    original = runtime._durable_write
    def write(path, state):
        writes.append(Path(path))
        original(path, state)
    monkeypatch.setattr(runtime, "_durable_write", write)
    path = tmp_path / "status.json"
    writer = runtime.StatusWriter(path)
    state = {"status": "watching", "last_progress": {"position": 1}}
    assert writer.save(state)
    for _ in range(10):
        clock[0] += 2
        assert writer.save(state)
    assert len(writes) == 1
    clock[0] = 131
    assert writer.save(state)
    assert len(writes) == 3  # One backup and one primary for the heartbeat.
    state["last_progress"]["position"] = 2
    assert writer.save(state) and len(writes) == 5
    path.write_text('{}', encoding="utf-8")  # Never mask an external modification.
    assert writer.save(state) and len(writes) == 7
    assert json.loads(path.read_text())["last_progress"]["position"] == 2


class SchemaDB:
    def __init__(self, state):
        self.state = state
        self.statements = []

    @contextmanager
    def _connection(self):
        yield self

    def execute(self, statement):
        self.statements.append(statement)
        row = ({"definition": "installed contract"} if statement.startswith("SELECT pg_get_viewdef") else self.state)
        return SimpleNamespace(fetchone=lambda: row)


def test_current_qfq_schema_checks_catalog_without_ddl():
    definition = "installed contract"
    db = SchemaDB({"checkpoint_exists": True, "bars_exist": True, "summary_exists": True,
                   "schema_tag": qfq._schema_tag(definition), "view_definition": definition})
    qfq.init_qfq_schema(db)
    assert db.statements == [qfq._SCHEMA_STATE]


@pytest.mark.parametrize("field,value", [("summary_exists", False), ("checkpoint_exists", False),
                                         ("schema_tag", None), ("view_definition", "changed contract")])
def test_qfq_schema_migration_is_bounded_and_marks_exact_view_contract(field, value):
    definition = "installed contract"
    state = {"checkpoint_exists": True, "bars_exist": True, "summary_exists": True,
             "schema_tag": qfq._schema_tag(definition), "view_definition": definition}
    state[field] = value
    db = SchemaDB(state)
    qfq.init_qfq_schema(db)
    assert "SET LOCAL lock_timeout = '5s'" in db.statements
    assert qfq._DDL in db.statements
    assert db.statements[-1] == "COMMENT ON VIEW daily_bar_qfq_current IS '" + qfq._schema_tag(definition) + "'"
