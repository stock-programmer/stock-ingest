"""Optional markets change scheduling policy, never historical validation."""
from datetime import date, datetime
import json

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy


END = "2026-10-01"
BJ, SH = "bj.920008", "sh.600001"
INSTANT = datetime.fromisoformat("2026-10-02T11:00:00+08:00").timestamp()


def make_daemon(tmp_path, optional=("bj",), probe=None):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data",
                    optional_markets=list(optional))
    daemon = Daemon(config, None, Policy(), clock=lambda: INSTANT, follow_latest=True,
                    process_probe=probe or (lambda *_: False), reconcile=False)
    daemon.launches = []
    daemon.launcher = lambda job: daemon.launches.append(daemon.state.get("retry_symbols")) or 999
    return daemon


def write_job(daemon, result, *, checks=(), symbols=(BJ, SH), subset=False):
    job = daemon.data / "runs" / f"case-{len(list(daemon.data.glob('runs/*')))}"
    job.mkdir(parents=True)
    started = {"event": "run_started", "selection": "subset" if subset else "all",
               "symbols_requested": list(symbols), "symbols": len(symbols)}
    final = {"event": "run_finished", **result}
    events = [started, *checks, final]
    (job / "progress.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    command = ["python", "collect", "--end", END]
    if subset:
        command.extend(["--symbols", ",".join(symbols)])
    state = {"status": result["status"], "result": final, "command": command,
             "started_at": "2026-10-02T10:00:00+08:00", "collector_pid": 11, "supervisor_pid": 12,
             "exit_code": 0 if result["status"] == "completed" else 2}
    (job / "status.json").write_text(json.dumps(state), encoding="utf-8")
    pointer = {"job_dir": str(job), "end_date": END, "started_at": state["started_at"]}
    (daemon.data / "current-collection.json").write_text(json.dumps(pointer), encoding="utf-8")
    return job, state, pointer


def check(symbol, errors=0, **extra):
    return {"event": "security_checked", "symbol": symbol, "errors": errors, **extra}


def legacy(**extra):
    return {"status": "incomplete", "restartable": False, "stop_reason": "pending_data_review",
            "errors": 2, "processed": 2, "skipped": 0, "unprocessed": 0,
            "retry_symbols": [], "review_symbols": [BJ], "industry_pending": {}, **extra}


def finish(daemon, result, **kwargs):
    job, state, pointer = write_job(daemon, result, **kwargs)
    daemon.handle_finished_job(job, state, END, pointer)
    # Interpretation must not alter the on-disk result or validation evidence.
    assert json.loads((job / "status.json").read_text())["result"] == state["result"]
    return job


def test_current_deferred_errors_do_not_create_review_or_retry(tmp_path):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(status="completed", errors=0, validation_errors=2, deferred_errors=2,
                         deferred_symbols=[BJ], review_symbols=[]),
           checks=[check(BJ, 0, validation_errors=2, deferred=True), check(SH)])
    assert daemon.state["scope_has_review"] is False
    assert daemon.state["last_scope_status"] == "completed"
    assert daemon.state["retry_symbols"] is None and not daemon.launches


def test_old_worker_only_bj_errors_can_finish_under_current_policy(tmp_path):
    daemon = make_daemon(tmp_path)
    job = finish(daemon, legacy(), checks=[check(BJ, 2), check(SH)])
    assert daemon.state["last_scope_status"] == "completed"
    assert daemon.state["finished_end_date"] == END
    assert daemon.state["handled_job"] == str(job)
    assert daemon.state["required_market_result"]["errors"] == 0
    assert daemon.state["required_market_result"]["deferred_symbols"] == [BJ]


def test_legacy_without_symbol_summary_uses_complete_error_journal(tmp_path):
    daemon = make_daemon(tmp_path)
    result = legacy(permanent_source_failures=1)
    result.pop("retry_symbols")
    result.pop("review_symbols")
    finish(daemon, result, checks=[check(BJ, 2, failure_details=[{
        "attempts": [{"retryable": False, "error": "ProviderError: malformed"}]}]), check(SH)])
    assert daemon.state["last_scope_status"] == "completed"


def test_sh_errors_remain_blocking_with_bj_optional(tmp_path):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(errors=3, review_symbols=[BJ, SH]), checks=[check(BJ, 2), check(SH, 1)])
    assert daemon.state["last_scope_status"] == "needs_review"
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["required_market_result"]["errors"] == 1


def test_only_required_symbols_enter_retry_queue(tmp_path):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(restartable=True, retry_symbols=[BJ, SH], review_symbols=[], errors=3),
           checks=[check(BJ, 2), check(SH, 1)])
    assert daemon.state["status"] == "backoff"
    assert daemon.state["retry_symbols"] == [SH]
    assert daemon.state["scope_has_review"] is False


def test_old_optional_retry_only_can_finish_without_another_request(tmp_path):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(restartable=True, retry_symbols=[BJ], review_symbols=[]),
           checks=[check(BJ, 2), check(SH)])
    assert daemon.state["last_scope_status"] == "completed"
    assert not daemon.launches


@pytest.mark.parametrize("checks,changes", [
    ([check(BJ, 2)], {}),
    ([check(BJ, 1), check(SH)], {}),
    ([check(BJ, 2), check(BJ)], {}),
    ([check(BJ, 2), check(SH)], {"processed": 3}),
])
def test_incomplete_or_unreconciled_journal_cannot_certify_completion(tmp_path, checks, changes):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(**changes), checks=checks)
    assert daemon.state["last_scope_status"] == "needs_review"
    assert daemon.state["required_market_result"]["error_count_confirmed"] is False


@pytest.mark.parametrize("symbol,expected", [(BJ, "completed"), (SH, "needs_review")])
def test_legacy_industry_pending_respects_current_market_policy(tmp_path, symbol, expected):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(errors=0, review_symbols=[], industry_pending={symbol: "missing"}),
           checks=[check(BJ), check(SH)])
    assert daemon.state["last_scope_status"] == expected


@pytest.mark.parametrize("reason,status,retry_after", [
    ("source_access_denied", 403, None), ("source_access_denied", 401, None),
    ("source_rate_limited", 429, "120"), ("source_retry_after", 503, "60"),
])
def test_optional_market_does_not_exempt_global_source_stops(tmp_path, reason, status, retry_after):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(restartable=status not in {401, 403}, retry_symbols=[BJ], review_symbols=[],
                         stop_reason=reason), checks=[check(BJ, 2, failure_details=[{
        "attempts": [{"http_status": status, "retry_after": retry_after}]}]), check(SH)])
    assert daemon.state.get("last_scope_status") != "completed"
    assert daemon.state["last_reason"] != "required_markets_completed"
    assert not daemon.launches


def test_full_scope_evidence_can_clear_old_optional_sticky_review(tmp_path):
    daemon = make_daemon(tmp_path)
    daemon.state.update(scope_retry_end=END, scope_has_review=True)
    finish(daemon, legacy(), checks=[check(BJ, 2), check(SH)])
    assert daemon.state["scope_has_review"] is False
    assert daemon.state["last_scope_status"] == "completed"


def test_optional_subset_does_not_clear_unknown_or_required_prior_review(tmp_path):
    daemon = make_daemon(tmp_path)
    daemon.state.update(scope_retry_end=END, scope_has_review=True, scope_full_run_seen=True)
    finish(daemon, legacy(processed=1), checks=[check(BJ, 2)], symbols=[BJ], subset=True)
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["last_scope_status"] == "needs_review"


def test_saved_optional_retry_queue_is_filtered_again_before_launch(tmp_path):
    daemon = make_daemon(tmp_path)
    daemon.state.update(scope_retry_end=END, scope_full_run_seen=True, retry_symbols=[BJ],
                        next_restart_at="2026-10-02T10:00:00+08:00")
    assert daemon.launch() is False
    assert not daemon.launches
    assert daemon.state["last_scope_status"] == "completed"


def test_removing_optional_policy_invalidates_previous_completion_and_launches_full_scope(tmp_path):
    daemon = make_daemon(tmp_path)
    finish(daemon, legacy(), checks=[check(BJ, 2), check(SH)])
    resumed = make_daemon(tmp_path, optional=[])
    assert resumed.state["policy_refresh_required"] is True
    assert resumed.state["finished_end_date"] is None
    assert resumed.tick()
    assert resumed.launches == [None]
    assert resumed.state["scope_full_run_seen"] is False
    assert resumed.state["optional_markets"] == []


def test_enabling_optional_policy_reinterprets_already_handled_full_report(tmp_path):
    daemon = make_daemon(tmp_path, optional=[])
    finish(daemon, legacy(), checks=[check(BJ, 2), check(SH)])
    assert daemon.state["last_scope_status"] == "needs_review"
    resumed = make_daemon(tmp_path)
    assert resumed.state["handled_job"] is None
    assert resumed.tick()
    assert resumed.state["last_scope_status"] == "completed"
    assert resumed.state["scope_has_review"] is False
    assert not resumed.launches


def test_policy_tightening_adopts_live_worker_then_schedules_required_scope(tmp_path):
    daemon = make_daemon(tmp_path)
    write_job(daemon, legacy(status="completed", errors=0, validation_errors=2, deferred_errors=2,
                             deferred_symbols=[BJ], review_symbols=[]),
              checks=[check(BJ, 0, validation_errors=2, deferred=True), check(SH)])
    daemon.save(status="watching")
    resumed = make_daemon(tmp_path, optional=[], probe=lambda *_: True)
    assert resumed.tick()
    assert resumed.state["status"] == "watching" and not resumed.launches
    assert resumed.state["policy_refresh_required"] is True
    resumed.probe = lambda *_: False
    assert resumed.tick()
    assert resumed.launches == [None]
    assert resumed.state["finished_end_date"] is None


def test_policy_tightening_cannot_override_access_denial(tmp_path):
    daemon = make_daemon(tmp_path)
    write_job(daemon, legacy(stop_reason="source_access_denied"), checks=[check(BJ, 2), check(SH)])
    daemon.save(status="watching")
    resumed = make_daemon(tmp_path, optional=[])
    assert resumed.tick() is False
    assert resumed.state["status"] == "blocked"
    assert not resumed.launches


def test_tightened_scope_intent_survives_restart_before_new_launch(tmp_path):
    daemon = make_daemon(tmp_path)
    job, state, pointer = write_job(daemon, legacy(), checks=[check(BJ, 2), check(SH)])
    pointer["scope_retry_count"] = 2
    (daemon.data / "current-collection.json").write_text(json.dumps(pointer), encoding="utf-8")
    daemon.save(status="idle", finished_end_date=END, scope_retry_end=END, scope_retry_count=2)
    stricter = make_daemon(tmp_path, optional=[])
    assert stricter.handle_finished_job(job, state, END, pointer)
    assert stricter.state["policy_refresh_required"] is True
    resumed = make_daemon(tmp_path, optional=[])
    assert resumed.tick()
    assert resumed.launches == [None]
    assert resumed.state["scope_retry_count"] == 0
    assert resumed.state["policy_refresh_required"] is False
