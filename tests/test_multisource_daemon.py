"""Resolved redundant-source failures must not become permanent review work."""
from datetime import date, datetime
import json

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import Daemon, Policy


END = "2026-10-01"
RETRY = "sh.600001"
REVIEW = "sh.600002"


@pytest.fixture
def daemon(tmp_path):
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    instant = datetime.fromisoformat("2026-10-02T11:00:00+08:00").timestamp()
    item = Daemon(config, None, Policy(), clock=lambda: instant, follow_latest=True,
                  process_probe=lambda *_: False, reconcile=False)
    item.launcher = lambda _: pytest.fail("Inspecting completed synthetic jobs must not launch a process")
    return item


def finish(daemon, result, *, checks=(), subset=False):
    job = daemon.data / "runs" / f"case-{len(list((daemon.data / 'runs').glob('*')))}"
    job.mkdir(parents=True)
    started = {"event": "run_started", "symbols": 1 if subset else 2,
               "selection": "subset" if subset else "all"}
    final = {"event": "run_finished", **result}
    events = [started, *checks, final]
    (job / "progress.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    command = ["python", "collect", "--end", END]
    if subset:
        command.extend(["--symbols", RETRY])
    state = {"result": final, "command": command,
             "exit_code": 0 if result["status"] == "completed" else 2}
    assert daemon.handle_finished_job(job, state, END)


def completed(**extra):
    return {"status": "completed", "restartable": False,
            "review_symbols": [], "retry_symbols": [], "errors": 0, **extra}


def test_replaced_permanent_source_failure_can_finish_without_review(daemon):
    finish(daemon, completed(permanent_source_failures=1, source_failures=1), checks=[{
        "event": "security_checked", "symbol": RETRY, "errors": 0, "warnings": 1,
        "failure_details": [{"source": "unavailable", "attempts": [{"retryable": False}]}],
    }])
    assert daemon.state["scope_has_review"] is False
    assert daemon.state["status"] == "idle"
    assert daemon.state["last_scope_status"] == "completed"


@pytest.mark.parametrize("explicit", [False, None])
def test_legacy_report_without_valid_review_list_preserves_permanent_failure_interpretation(daemon, explicit):
    result = {"status": "completed", "restartable": False, "permanent_source_failures": 1}
    if explicit is None:
        result["review_symbols"] = None
    finish(daemon, result)
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["last_scope_status"] == "needs_review"


def test_unresolved_errors_without_retry_targets_still_require_review(daemon):
    finish(daemon, completed(errors=1))
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["last_scope_status"] == "needs_review"


def test_industry_pending_is_not_hidden_by_an_empty_review_list(daemon):
    finish(daemon, completed(industry_pending={REVIEW: "missing"}))
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["last_scope_status"] == "needs_review"


def test_retry_only_errors_can_recover_without_a_sticky_review_flag(daemon):
    finish(daemon, {"status": "incomplete", "restartable": True,
                   "retry_symbols": [RETRY], "review_symbols": [], "errors": 1,
                   "permanent_source_failures": 1}, checks=[{
                       "event": "security_checked", "symbol": RETRY, "errors": 1,
                   }])
    assert daemon.state["status"] == "backoff"
    assert daemon.state["scope_has_review"] is False
    finish(daemon, completed(), subset=True)
    assert daemon.state["last_scope_status"] == "completed"


def test_successful_subset_does_not_erase_earlier_real_review_work(daemon):
    finish(daemon, {"status": "incomplete", "restartable": True,
                   "retry_symbols": [RETRY], "review_symbols": [REVIEW], "errors": 2})
    assert daemon.state["scope_has_review"] is True
    finish(daemon, completed(permanent_source_failures=1), subset=True)
    assert daemon.state["scope_has_review"] is True
    assert daemon.state["last_scope_status"] == "needs_review"


def test_non_retry_error_event_is_not_hidden_by_an_empty_review_list(daemon):
    finish(daemon, {"status": "incomplete", "restartable": True,
                   "retry_symbols": [RETRY], "review_symbols": [], "errors": 2}, checks=[{
                       "event": "security_checked", "symbol": REVIEW, "errors": 1,
                   }])
    assert daemon.state["scope_has_review"] is True
