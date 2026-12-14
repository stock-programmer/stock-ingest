"""Both price bases share one task, while their completion remains independent."""
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.transport import SourceError


DAY = date(2026, 6, 1)
NEXT = date(2026, 6, 2)
SH, OTHER, BJ = "sh.600001", "sh.600002", "bj.920001"


def qfq_result(status="VERIFIED", *, retryable=False, stop_policy=None):
    errors = int(status == "PENDING")
    return {"status": status, "verified_rows": int(not errors), "expected_sessions": 1,
            "checked_sessions": int(not errors), "errors": errors, "warnings": 0,
            "source_failures": int(errors and retryable), "retry_attempts": 0,
            "transient_source_failures": int(errors and retryable),
            "permanent_source_failures": 0, "retryable": retryable,
            "unresolved_source_failure": bool(errors and retryable),
            "stop_policy": stop_policy, "report": {"status": status}, "failure_details": []}


@pytest.fixture
def run_collection(monkeypatch, tmp_path):
    def run(*, symbols=(SH,), current=(), raw_conflicts=(), raw_error=None,
            qfq=None, start=None, end=DAY, enabled=True, optional=(), refresh=False,
            calendar_days=None):
        calls, qfq_calls, events, finished, run_configs, saved = [], [], [], [], [], []
        calendar_days = calendar_days if calendar_days is not None else [DAY]
        config = SimpleNamespace(start_date=DAY, publication_cutoff=lambda: end,
            data_dir=tmp_path, post_request_delay_seconds=1, http_proxy_mode="direct",
            source_attempts=2, daily_sources={m: ["tencent", "sina"] for m in ("sh", "sz", "bj")},
            daily_fallback_sources={}, optional_markets=list(optional), consecutive_failure_limit=3,
            qfq_enabled=enabled, qfq_sources={m: ["tencent", "eastmoney"] for m in ("sh", "sz", "bj")})

        def begin(left, right, scope, options):
            run_configs.append((left, right, scope, options))
            return "qfq-collection"

        db = SimpleNamespace(
            get_securities=lambda _: [Security(s, s) for s in symbols],
            get_industry_status=lambda scope: dict.fromkeys(scope, "mapped"),
            next_start_dates=lambda scope, _: {s: end + timedelta(days=1) if s in current else DAY for s in scope},
            pending_symbols=lambda _s, _e, scope: scope,
            pending_checkpoint_symbols=lambda *_: [], start_run=begin,
            save_result=lambda _r, s, _p, _q, result, *_: saved.append((s, result)),
            finish_run=lambda _r, status, summary: finished.append((status, deepcopy(summary))),
            get_summary=lambda _: {})
        for name, source in (("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                             ("SinaProvider", "sina"), ("EastMoneyProvider", "eastmoney"),
                             ("SohuProvider", "sohu")):
            monkeypatch.setattr(cli, name, lambda *_, source=source: SimpleNamespace(
                source=source, last_raw_ids=[], close=lambda: None))
        calendar_calls = []

        def calendar(_config, _transport, _bao, floor, cutoff):
            calendar_calls.append((floor, cutoff))
            return list(calendar_days)

        monkeypatch.setattr(cli, "trading_calendar", calendar)
        monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append(dict(event=event, **fields)))

        def fetch(_transport, provider, symbol, floor, cutoff, _attempts):
            calls.append((symbol, provider.source, floor, cutoff))
            if raw_error is not None and provider.source == "tencent":
                return None, [{"error": str(raw_error), "retryable": True}], raw_error
            close = "11" if symbol in raw_conflicts and provider.source == "sina" else "10"
            bars = [Bar(d, Decimal(10), Decimal(12), Decimal(9), Decimal(close), Decimal(100), Decimal(1000))
                    for d in calendar_days if floor <= d <= cutoff]
            return Batch(provider.source, symbol, bars, ["raw"], {"adjustment": "unadjusted"}), [], None

        def adjusted(_config, _db, _transport, security, days, floor, cutoff, _run_id, **kwargs):
            qfq_calls.append((security.symbol, list(days), floor, cutoff, kwargs))
            value = (qfq or {}).get(security.symbol, qfq_result())
            if isinstance(value, BaseException):
                raise value
            return deepcopy(value)

        monkeypatch.setattr(cli, "fetch_source", fetch)
        monkeypatch.setattr(cli, "collect_qfq_security", adjusted)
        try:
            code = cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
                symbols=None, start=start, end=end, refresh=refresh))
        except Exception as error:
            return SimpleNamespace(error=error, events=events, calls=calls, qfq_calls=qfq_calls,
                                   finished=finished, saved=saved)
        return SimpleNamespace(code=code, events=events, calls=calls, qfq_calls=qfq_calls,
                               finished=finished, summary=finished[-1][1], saved=saved,
                               run_configs=run_configs, calendar_calls=calendar_calls)
    return run


def test_raw_current_still_backfills_qfq_and_emits_one_completion(run_collection):
    result = run_collection(current=[SH])
    assert result.code == 0 and not result.calls and not result.saved
    assert len(result.qfq_calls) == 1
    assert [e["event"] for e in result.events] == ["run_started", "security_checked", "run_finished"]
    assert result.summary["qfq"]["verified_symbols"] == 1
    assert result.summary["processed"] == 1 and result.summary["skipped"] == 0
    assert result.summary["price_bases"] == ["unadjusted", "qfq"]
    assert result.run_configs[0][3]["price_bases"] == ["unadjusted", "qfq"]


def test_both_current_skip_once(run_collection):
    result = run_collection(current=[SH], qfq={SH: qfq_result("SKIPPED")})
    assert result.code == 0 and result.summary["skipped"] == 1
    assert result.summary["qfq"]["skipped"] == 1
    assert len([e for e in result.events if e["event"] == "security_skipped"]) == 1


def test_raw_success_does_not_hide_qfq_data_failure(run_collection):
    result = run_collection(qfq={SH: qfq_result("PENDING")})
    assert result.code == 2 and result.saved[0][1].verified
    assert result.summary["review_symbols"] == [SH]
    assert result.summary["retry_symbols"] == [] and not result.summary["restartable"]
    assert result.summary["qfq"]["pending_symbols"] == 1
    assert len([e for e in result.events if e["event"] == "security_checked"]) == 1


def test_qfq_success_does_not_hide_raw_conflict(run_collection):
    result = run_collection(raw_conflicts=[SH])
    assert result.code == 2 and result.summary["review_symbols"] == [SH]
    assert result.summary["qfq"]["verified_symbols"] == 1


def test_qfq_transient_error_has_exact_retry_scope(run_collection):
    result = run_collection(symbols=[SH, OTHER], current=[SH, OTHER],
                            qfq={SH: qfq_result("PENDING", retryable=True)})
    assert result.code == 2 and result.summary["retry_symbols"] == [SH]
    assert result.summary["review_symbols"] == [] and result.summary["restartable"]


def test_raw_conflict_remains_review_when_qfq_times_out(run_collection):
    result = run_collection(raw_conflicts=[SH], qfq={SH: qfq_result("PENDING", retryable=True)})
    assert result.code == 2 and result.summary["review_symbols"] == [SH]
    assert result.summary["retry_symbols"] == [] and not result.summary["restartable"]


def test_recovered_qfq_source_failures_do_not_stop_raw_conflict_traversal(run_collection):
    symbols = [f"sh.{600001 + number}" for number in range(4)]
    recovered = qfq_result()
    recovered.update(source_failures=1, transient_source_failures=1, warnings=1,
                     failure_details=[{"source": "eastmoney", "price_basis": "qfq", "failure_scope": "source"}])
    result = run_collection(symbols=symbols, raw_conflicts=symbols, qfq=dict.fromkeys(symbols, recovered))
    assert result.code == 2 and result.summary["processed"] == 4
    assert result.summary["unprocessed"] == 0 and result.summary["review_symbols"] == symbols
    assert result.summary["retry_symbols"] == []
    assert result.summary["source_failures"] == 4 and result.summary["qfq"]["verified_symbols"] == 4
    assert result.summary["stop_reason"] == "pending_data_review"


def test_qfq_data_conflict_with_excluded_source_is_not_a_transport_stop(run_collection):
    symbols = [f"sh.{600001 + number}" for number in range(4)]
    conflict = qfq_result("PENDING")
    conflict.update(source_failures=1, permanent_source_failures=1, unresolved_source_failure=False)
    result = run_collection(symbols=symbols, current=symbols, qfq=dict.fromkeys(symbols, conflict))
    assert result.code == 2 and result.summary["processed"] == 4
    assert result.summary["unprocessed"] == 0 and result.summary["review_symbols"] == symbols
    assert result.summary["stop_reason"] != "consecutive_source_failures"


def test_qfq_exhausted_sources_still_bound_transport_failures(run_collection):
    symbols = [f"sh.{600001 + number}" for number in range(4)]
    exhausted = qfq_result("PENDING", retryable=True)
    result = run_collection(symbols=symbols, current=symbols, qfq=dict.fromkeys(symbols, exhausted))
    assert result.code == 2 and result.summary["processed"] == 3
    assert result.summary["unprocessed"] == 1 and result.summary["retry_symbols"] == symbols
    assert result.summary["stop_reason"] == "consecutive_source_failures"


@pytest.mark.parametrize("status", [403, 429])
def test_replaced_qfq_source_access_error_does_not_abort_later_symbols(run_collection, status):
    recovered = qfq_result()
    failure = {"source": "eastmoney", "price_basis": "qfq", "failure_scope": "source",
               "attempts": [{"http_status": status, "retryable": status == 429}]}
    recovered.update(source_failures=1, warnings=1, failure_details=[failure],
                     transient_source_failures=int(status == 429), permanent_source_failures=int(status == 403))
    result = run_collection(symbols=[SH, OTHER], qfq={SH: recovered})
    assert result.code == 0 and result.summary["processed"] == 2
    assert result.summary["errors"] == 0 and result.summary["retry_symbols"] == []
    first = next(event for event in result.events if event["event"] == "security_checked")
    assert first["failure_details"] == [failure]
    assert [call[0] for call in result.qfq_calls] == [SH, OTHER]


@pytest.mark.parametrize("status", [401, 403, 429])
def test_raw_access_failure_does_not_prevent_qfq_or_other_independent_sources(run_collection, status):
    result = run_collection(symbols=[SH, OTHER], raw_error=SourceError("blocked", http_status=status))
    assert result.code == 2 and len(result.qfq_calls) == 2
    assert len(result.calls) == 4 and result.summary["unprocessed"] == 0
    assert [call[1] for call in result.calls] == ["tencent", "sina", "tencent", "sina"]


def test_qfq_limit_stops_later_raw_and_preserves_retry_after(run_collection):
    stop = {"restartable": True, "stop_reason": "source_rate_limited", "retry_after_seconds": 90}
    result = run_collection(symbols=[SH, OTHER], qfq={SH: qfq_result("PENDING", retryable=True, stop_policy=stop)})
    assert result.code == 2 and {call[0] for call in result.calls} == {SH}
    assert result.summary["retry_symbols"] == [SH, OTHER]
    assert result.summary["retry_after_seconds"] == 90


def test_qfq_crash_never_leaves_a_successful_final_event(run_collection):
    result = run_collection(qfq={SH: RuntimeError("crash after raw commit")})
    assert isinstance(result.error, RuntimeError) and result.saved[0][1].verified
    assert not any(e["event"] == "run_finished" for e in result.events)
    assert result.finished[-1][0] == "failed"


def test_local_raw_refresh_keeps_full_qfq_history_and_calendar(run_collection):
    result = run_collection(start=NEXT, end=NEXT, calendar_days=[DAY, NEXT], refresh=True)
    assert result.code == 0 and all(call[2] == NEXT for call in result.calls)
    assert result.calendar_calls == [(DAY, NEXT)]
    assert result.qfq_calls[0][1:4] == ([DAY, NEXT], DAY, NEXT)
    assert result.qfq_calls[0][4]["refresh"] is True
    assert result.run_configs[0][:2] == (DAY, NEXT)


def test_no_raw_trading_day_still_checks_full_qfq_scope(run_collection):
    result = run_collection(start=NEXT, end=NEXT, calendar_days=[DAY])
    assert result.code == 0 and not result.calls
    assert result.run_configs[0][:2] == (DAY, DAY)
    assert result.qfq_calls[0][2:4] == (DAY, DAY)


def test_optional_qfq_failure_is_visible_but_does_not_block_required_market(run_collection):
    result = run_collection(symbols=[BJ, SH], current=[BJ, SH], optional=["bj"],
                            qfq={BJ: qfq_result("PENDING")})
    assert result.code == 0 and result.summary["deferred_symbols"] == [BJ]
    assert result.summary["qfq"]["pending_symbols"] == 1
    assert result.summary["qfq"]["errors"] == 0 and result.summary["qfq"]["deferred_errors"] == 1


def test_optional_qfq_access_denial_remains_a_global_stop(run_collection):
    stop = {"restartable": False, "stop_reason": "source_access_denied"}
    result = run_collection(symbols=[BJ, SH], current=[BJ, SH], optional=["bj"],
                            qfq={BJ: qfq_result("PENDING", stop_policy=stop)})
    assert result.code == 2 and result.summary["stop_reason"] == "source_access_denied"
    assert not result.summary["restartable"] and [call[0] for call in result.qfq_calls] == [SH, BJ]


def test_disabled_configuration_keeps_raw_only_task(run_collection):
    result = run_collection(enabled=False)
    assert result.code == 0 and not result.qfq_calls and "qfq" not in result.summary
    assert result.summary["price_bases"] == ["unadjusted"]


@pytest.mark.parametrize("enabled,expected", [(True, [OTHER, SH, BJ]), (False, [BJ, OTHER, SH])])
def test_qfq_prioritizes_required_markets_without_changing_group_or_raw_only_order(run_collection, enabled, expected):
    result = run_collection(symbols=[BJ, OTHER, SH], optional=["bj"], enabled=enabled)
    assert result.code == 0
    assert result.summary["symbols_requested"] == expected
    assert result.run_configs[0][2] == expected
    checked = [event for event in result.events if event["event"] == "security_checked"]
    assert [(event["symbol"], event["position"]) for event in checked] == list(zip(expected, [1, 2, 3]))
    assert list(dict.fromkeys(call[0] for call in result.calls)) == expected


def test_cli_initializes_qfq_schema_before_collection(monkeypatch, tmp_path):
    actions = []
    config = SimpleNamespace(root=tmp_path, database_dsn="unused", data_dir=tmp_path,
        amount_tolerance_cny=Decimal(0), post_request_delay_seconds=1,
        request_timeout_seconds=20, http_proxy_mode="direct", qfq_enabled=True)
    database = object()
    monkeypatch.setattr(cli.Config, "load", lambda _: config)
    monkeypatch.setattr(cli, "Database", lambda *_a, **_k: database)
    monkeypatch.setattr(cli, "Transport", lambda *_: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(cli, "init_qfq_schema", lambda db: actions.append(("init", db)))
    monkeypatch.setattr(cli, "collect", lambda _c, db, _t, _a: actions.append(("collect", db)) or 0)
    assert cli.main(["collect"]) == 0
    assert actions == [("init", database), ("collect", database)]
