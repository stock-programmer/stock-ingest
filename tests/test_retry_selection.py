"""A retry may repair transport failures without repeating data-review work."""
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.providers import ProviderError
from stock_ingest.transport import SourceError


DAY = date(2026, 6, 1)
SYMBOLS = [f"sz.{number:06d}" for number in range(1, 7)]


@pytest.fixture
def run_collection(monkeypatch, tmp_path):
    def run(*, symbols=SYMBOLS, source_errors=None, conflicts=(), recovered=(),
            up_to_date=(), verified=(), failure_limit=3, requested=None):
        source_errors = source_errors or {}
        events, saved, summaries, calls = [], [], [], []
        selected = [symbol for symbol in symbols if requested is None or symbol in requested]
        config = SimpleNamespace(
            start_date=DAY, publication_cutoff=lambda: DAY, data_dir=tmp_path,
            post_request_delay_seconds=1, http_proxy_mode="direct", source_attempts=2,
            daily_sources={"sz": ["tencent", "sina"]}, consecutive_failure_limit=failure_limit,
        )
        db = SimpleNamespace(
            get_securities=lambda _: [Security(symbol, symbol) for symbol in selected],
            get_industry_status=lambda scope: dict.fromkeys(scope, "mapped"),
            next_start_dates=lambda scope, _: {
                symbol: DAY + timedelta(days=symbol in up_to_date) for symbol in scope},
            pending_symbols=lambda _start, _end, scope: [symbol for symbol in scope if symbol not in verified],
            start_run=lambda *_: "test-retry-scope",
            save_result=lambda run_id, symbol, primary, secondary, result, *_: saved.append((symbol, result)),
            finish_run=lambda run_id, status, summary: summaries.append((status, deepcopy(summary))),
            get_summary=lambda _: {},
        )
        monkeypatch.setattr(cli, "BaoStockProvider", lambda *_: SimpleNamespace(last_raw_ids=[], close=lambda: None))
        monkeypatch.setattr(cli, "TencentProvider", lambda *_: SimpleNamespace(source="tencent"))
        monkeypatch.setattr(cli, "SinaProvider", lambda *_: SimpleNamespace(source="sina"))
        monkeypatch.setattr(cli, "trading_calendar", lambda *_: [DAY])
        monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append({"event": event, **fields}))

        def fetch(_transport, provider, symbol, *_):
            calls.append((symbol, provider.source))
            error = source_errors.get((symbol, provider.source))
            if error is not None:
                return None, [{"error": str(error)}], error
            close = "10.5" if symbol in conflicts and provider.source == "sina" else "10"
            bar = Bar(DAY, Decimal("10"), Decimal("11"), Decimal("9"), Decimal(close),
                      Decimal("100"), Decimal("1000"), True)
            batch = Batch(provider.source, symbol, [bar], [f"evidence-{provider.source}"],
                          {"adjustment": "unadjusted"})
            attempts = [{"error": "recovered network timeout", "retryable": True}] if (
                symbol, provider.source) in recovered else []
            return batch, attempts, None

        monkeypatch.setattr(cli, "fetch_source", fetch)
        code = cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
            symbols=requested, start=None, end=DAY, refresh=False))
        return SimpleNamespace(
            code=code, events=events, saved=saved, summaries=summaries, calls=calls,
            started=next(event for event in events if event["event"] == "run_started"),
            finished=next(event for event in events if event["event"] == "run_finished"),
        )
    return run


def test_retry_scope_excludes_data_conflicts_and_permanent_parse_errors(run_collection):
    first, conflict, invalid, healthy, last = SYMBOLS[:5]
    result = run_collection(
        symbols=SYMBOLS[:5], conflicts=[conflict],
        source_errors={
            (first, "tencent"): SourceError("timeout"),
            (invalid, "tencent"): ProviderError("invalid response identity"),
            (last, "tencent"): SourceError("timeout"),
            (last, "sina"): SourceError("connection reset"),
        },
    )
    assert result.finished["retry_symbols"] == [first, last]
    assert result.finished["review_symbols"] == [conflict, invalid]
    assert result.finished["restartable"] is True
    assert result.finished["processed"] == 5
    assert result.finished["position"] == 5
    assert result.finished["unprocessed"] == 0
    assert result.summaries[-1][1]["retry_symbols"] == [first, last]
    assert result.summaries[-1][1]["review_symbols"] == [conflict, invalid]
    assert result.finished["symbols_requested"] == SYMBOLS[:5]
    assert result.summaries[-1][1]["symbols_requested"] == SYMBOLS[:5]


def test_one_permanent_source_error_excludes_stock_even_when_other_source_timed_out(run_collection):
    symbol = SYMBOLS[0]
    result = run_collection(symbols=[symbol], source_errors={
        (symbol, "tencent"): SourceError("timeout"),
        (symbol, "sina"): ProviderError("not valid JSON"),
    })
    assert result.finished["retry_symbols"] == []
    assert result.finished["review_symbols"] == [symbol]
    # Older consumers retain the prior aggregate contract; new consumers use
    # the exact queue and must not widen an empty retry list to all stocks.
    assert result.finished["restartable"] is True


def test_recovered_request_is_not_selected_again(run_collection):
    symbol = SYMBOLS[0]
    result = run_collection(symbols=[symbol], recovered=[(symbol, "tencent")])
    assert result.finished["status"] == "completed"
    assert result.finished["retry_attempts"] == 1
    assert result.finished["retry_symbols"] == []
    assert result.finished["review_symbols"] == []


def test_source_rate_limit_keeps_exact_retry_without_aborting_later_stocks(run_collection):
    conflict, limited, untouched = SYMBOLS[:3]
    result = run_collection(
        symbols=[conflict, limited, untouched], conflicts=[conflict],
        source_errors={(limited, "tencent"): SourceError("limited", http_status=429, retry_after="60")},
    )
    assert result.finished["retry_symbols"] == [limited]
    assert result.finished["review_symbols"] == [conflict]
    assert result.finished["position"] == 3
    assert result.finished["unprocessed"] == 0
    assert result.finished["retry_after_seconds"] == 60
    assert (untouched, "tencent") in result.calls and (limited, "sina") in result.calls


def test_failure_limit_preserves_order_and_unvisited_tail(run_collection):
    first, second, untouched = SYMBOLS[:3]
    result = run_collection(
        symbols=[first, second, untouched], failure_limit=2,
        source_errors={(symbol, "tencent"): SourceError("timeout") for symbol in (first, second)},
    )
    assert result.finished["retry_symbols"] == [first, second, untouched]
    assert result.finished["review_symbols"] == []
    assert result.finished["stop_reason"] == "consecutive_source_failures"
    assert result.finished["unprocessed"] == 1


def test_source_access_denied_does_not_prevent_remaining_scope(run_collection):
    denied, untouched = SYMBOLS[:2]
    result = run_collection(symbols=[denied, untouched], source_errors={
        (denied, "tencent"): SourceError("forbidden", http_status=403),
    })
    assert result.finished["retry_symbols"] == []
    assert result.finished["review_symbols"] == [denied]
    assert result.finished["restartable"] is False
    assert result.finished["unprocessed"] == 0 and (untouched, "sina") in result.calls
    assert result.finished["stop_reason"] == "permanent_source_failures"


@pytest.mark.parametrize("error", [PermissionError("archive inaccessible"), RuntimeError("unexpected failure")])
def test_non_network_error_is_not_classified_as_a_network_retry(run_collection, error):
    symbol = SYMBOLS[0]
    result = run_collection(symbols=[symbol], source_errors={(symbol, "tencent"): error})
    assert result.finished["retry_symbols"] == []
    assert result.finished["review_symbols"] == [symbol]


def test_tail_skips_emit_progress_until_full_position(run_collection):
    first, current, verified = SYMBOLS[:3]
    result = run_collection(symbols=[first, current, verified], up_to_date=[current], verified=[verified])
    progress = [event for event in result.events if event["event"] in {"security_checked", "security_skipped"}]
    assert [(event["event"], event["position"]) for event in progress] == [
        ("security_checked", 1), ("security_skipped", 2), ("security_skipped", 3)]
    assert [event["reason"] for event in progress[1:]] == ["already_current", "already_verified"]
    assert progress[-1]["total"] == 3
    assert progress[-1]["processed"] == 1
    assert progress[-1]["skipped"] == 2
    assert result.finished["position"] == result.finished["total_symbols"] == 3
    assert result.finished["retry_symbols"] == []
    assert result.finished["status"] == "completed"


def test_subset_is_identified_without_expanding_to_unrequested_stocks(run_collection):
    requested = [SYMBOLS[1], SYMBOLS[4]]
    result = run_collection(requested=requested, source_errors={(requested[1], "tencent"): SourceError("timeout")})
    assert result.started["symbols_requested"] == requested
    assert result.started["symbols"] == 2
    assert result.started["selection"] == "subset"
    assert result.finished["symbols_requested"] == requested
    assert result.finished["retry_symbols"] == [requested[1]]
    assert {symbol for symbol, _ in result.calls} == set(requested)


def test_all_skipped_scope_still_reports_completed_progress(run_collection):
    result = run_collection(up_to_date=SYMBOLS)
    assert result.started["selection"] == "all"
    assert result.started["symbols_requested"] == SYMBOLS
    assert result.finished["processed"] == 0
    assert result.finished["skipped"] == len(SYMBOLS)
    assert result.finished["position"] == len(SYMBOLS)
    assert result.finished["status"] == "completed"
    assert result.calls == []
