"""QFQ routing is durable scope; provider-local errors cannot stop other sources."""
from datetime import date
import io
import json
from types import SimpleNamespace

import pytest

from stock_ingest.config import Config
from stock_ingest.daemon import _global_source_stop
from stock_ingest.qfq import QFQ_RULE_VERSION
from stock_ingest.runtime import configured_qfq_policy, read_events
from test_daily_daemon import Clock, daily, job, write_json


BASES = ["unadjusted", "qfq"]


def config(tmp_path, *, reverse=False, fallback=(), enabled=True):
    base = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid/test", tmp_path / "data")
    values = {**vars(base), "qfq_enabled": enabled,
              "qfq_sources": {market: (["eastmoney", "tencent"] if reverse else ["tencent", "eastmoney"])
                              for market in ("sh", "sz", "bj")},
              "qfq_fallback_sources": {market: list(fallback) for market in ("sh", "sz", "bj")},
              "publication_cutoff": base.publication_cutoff}
    return SimpleNamespace(**values)


def current_job(settings, clock, *, status="completed", failures=()):
    directory, state = job(settings, clock, status=status)
    started = {"event": "run_started", "run_id": "test", "selection": "all", "symbols": 1,
               "price_bases": BASES, "qfq_policy": configured_qfq_policy(settings)}
    events = [started]
    if status != "running":
        state["result"].update(price_bases=BASES, qfq_policy=configured_qfq_policy(settings))
        events.extend([{"event": "security_checked", "symbol": "sh.600001", "errors": 0,
                        "failure_details": list(failures)}, state["result"]])
    write_json(directory / "status.json", state)
    (directory / "progress.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    return directory, state


def source_failure(code=403, **overrides):
    return {"price_basis": "qfq", "failure_scope": "source", "source": "eastmoney",
            "attempts": [{"http_status": code, "stop_reason": "source_access_denied"}], **overrides}


@pytest.mark.parametrize("code", [401, 403, 429])
@pytest.mark.parametrize("basis", ["qfq", "unadjusted"])
def test_explicit_source_http_failure_is_not_a_global_stop(code, basis):
    assert not _global_source_stop({}, [{"failure_details": [source_failure(code, price_basis=basis)]}])


@pytest.mark.parametrize("changes", [
    {"price_basis": None}, {"failure_scope": None}, {"price_basis": "unadjusted", "failure_scope": None},
    {"failure_scope": "local"},
])
def test_legacy_or_local_failure_still_blocks_global_scope(changes):
    assert _global_source_stop({}, [{"failure_details": [source_failure(**changes)]}])


@pytest.mark.parametrize("reason", ["configuration_error", "collector_lock_conflict", "user_interrupted"])
def test_local_guard_cannot_be_hidden_by_qfq_source_label(reason):
    failure = source_failure(attempts=[{"stop_reason": reason}])
    assert _global_source_stop({}, [{"failure_details": [failure]}])


def test_source_scoping_never_overrides_explicit_run_stop_or_error_event():
    event = {"failure_details": [source_failure()]}
    assert _global_source_stop({"stop_reason": "source_access_denied"}, [event])
    assert _global_source_stop({}, [event, {"event": "error", "message": "local archive damaged"}])


def test_policy_signature_preserves_source_and_fallback_order_without_aliasing(tmp_path):
    settings = config(tmp_path, fallback=("sina", "baostock"))
    signature = configured_qfq_policy(settings)
    assert signature["rule_version"] == QFQ_RULE_VERSION == "qfq_arbitration_v4_tencent_unresolved"
    assert signature["fallback_sources"]["sh"] == ["sina", "baostock"]
    assert signature != configured_qfq_policy(config(tmp_path, fallback=("baostock", "sina")))
    assert signature != configured_qfq_policy(config(tmp_path, reverse=True, fallback=("sina", "baostock")))
    settings.qfq_sources["sh"].reverse()
    assert signature["sources"]["sh"] == ["tencent", "eastmoney"]
    assert configured_qfq_policy(config(tmp_path, enabled=False)) is None


@pytest.mark.parametrize("new_options", [{"reverse": True}, {"fallback": ("sina",)}])
def test_same_day_idle_wakes_once_when_order_or_fallback_changes(tmp_path, new_options):
    clock, launches = Clock(), []
    old_settings = config(tmp_path)
    current_job(old_settings, clock)
    previous = daily(old_settings, clock, launches)
    assert previous.tick() and previous.state["status"] == "idle"
    previous.save(scope_retry_count=2, retry_symbols=["sh.600001"], last_retry_symbols=["sh.600001"])
    new_settings = config(tmp_path, **new_options)
    upgraded = daily(new_settings, clock, launches)
    assert upgraded.state["qfq_policy_refresh_required"]
    assert not upgraded.state["price_basis_refresh_required"]
    assert upgraded.tick()
    assert len(launches) == 1
    assert upgraded.state["scope_retry_count"] == 0
    assert upgraded.state["retry_symbols"] is None
    assert upgraded.state["last_retry_symbols"] is None
    pointer = json.loads((new_settings.data_dir / "current-collection.json").read_text())
    assert pointer["symbols"] is None
    assert pointer["qfq_policy"] == configured_qfq_policy(new_settings)
    assert upgraded.tick() and len(launches) == 1


def test_unchanged_qfq_policy_keeps_same_day_idle(tmp_path):
    clock, launches = Clock(), []
    settings = config(tmp_path)
    current_job(settings, clock)
    original = daily(settings, clock, launches)
    assert original.tick()
    resumed = daily(config(tmp_path), clock, launches)
    assert resumed.tick() and not launches
    assert resumed.state["status"] == "idle"
    assert not resumed.state["qfq_policy_refresh_required"]


def test_legacy_strict_rule_completion_wakes_once_for_new_arbitration_policy(tmp_path):
    clock, launches = Clock(), []
    settings = config(tmp_path)
    directory, state = current_job(settings, clock)
    previous = daily(settings, clock, launches)
    assert previous.tick() and previous.state["status"] == "idle"
    legacy = {**configured_qfq_policy(settings), "rule_version": "qfq_multi_source_v2"}
    previous.save(qfq_policy=legacy, scope_retry_count=2)
    state["result"]["qfq_policy"] = legacy
    write_json(directory / "status.json", state)
    events = [json.loads(line) for line in (directory / "progress.jsonl").read_text(encoding="utf-8").splitlines()]
    for event in events:
        if "qfq_policy" in event:
            event["qfq_policy"] = legacy
    (directory / "progress.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    upgraded = daily(settings, clock, launches)
    assert upgraded.state["qfq_policy_refresh_required"]
    assert upgraded.tick() and len(launches) == 1
    assert upgraded.state["scope_retry_count"] == 0
    pointer = json.loads((settings.data_dir / "current-collection.json").read_text())
    assert pointer["qfq_policy"]["rule_version"] == QFQ_RULE_VERSION
    assert upgraded.tick() and len(launches) == 1


def test_policy_migration_adopts_old_live_job_and_survives_restart(tmp_path):
    clock, launches = Clock(), []
    old_settings = config(tmp_path)
    directory, state = current_job(old_settings, clock, status="running")
    previous = daily(old_settings, clock, launches, alive=True)
    assert previous.tick()
    new_settings = config(tmp_path, fallback=("sina",))
    upgraded = daily(new_settings, clock, launches, alive=True)
    assert upgraded.tick() and not launches
    assert upgraded.state["qfq_policy_refresh_required"]
    current_job(old_settings, clock, failures=[source_failure()])
    resumed = daily(new_settings, clock, launches)
    assert resumed.tick()
    assert len(launches) == 1
    assert resumed.state["retry_symbols"] is None
    assert resumed.state["scope_retry_count"] == 0


def test_qfq_source_diagnostic_does_not_block_policy_migration(tmp_path):
    clock, launches = Clock(), []
    old_settings = config(tmp_path)
    current_job(old_settings, clock, failures=[source_failure()])
    original = daily(old_settings, clock, launches)
    assert original.tick()
    upgraded = daily(config(tmp_path, fallback=("sina",)), clock, launches)
    assert upgraded.tick() and len(launches) == 1


def test_raw_global_stop_still_blocks_qfq_policy_migration(tmp_path):
    clock, launches = Clock(), []
    old_settings = config(tmp_path)
    directory, state = current_job(old_settings, clock)
    state["result"].update(status="incomplete", restartable=False, stop_reason="source_access_denied")
    write_json(directory / "status.json", state)
    (directory / "progress.jsonl").write_text(json.dumps(state["result"]) + "\n", encoding="utf-8")
    previous = daily(old_settings, clock, launches)
    previous.save(status="watching")
    upgraded = daily(config(tmp_path, fallback=("sina",)), clock, launches)
    assert upgraded.tick() is False
    assert upgraded.state["status"] == "blocked" and not launches


def test_runtime_retains_run_policy_for_pre_finish_recovery(tmp_path):
    policy = configured_qfq_policy(config(tmp_path))
    events = [{"event": "run_started", "run_id": "test", "symbols": 1,
               "price_bases": BASES, "qfq_policy": policy},
              {"event": "run_finished", "processed": 1, "price_bases": BASES}]
    state = {}
    assert read_events(io.BytesIO("".join(json.dumps(event) + "\n" for event in events).encode()), state)
    assert state["qfq_policy"] == policy
