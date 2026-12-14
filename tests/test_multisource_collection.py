"""Exercise bounded fallback selection through the real collection entry point."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.transport import SourceError


DAY = date(2026, 6, 1)


@pytest.fixture
def collect_sources(monkeypatch, tmp_path):
    def run(values, *, symbols=None, fallbacks=("sohu", "eastmoney"), families=None,
            amounts=None, amount_tolerance=Decimal("0")):
        symbols = symbols or ["sh.600001"]
        events, calls, saved, summaries = [], [], [], []
        config = SimpleNamespace(
            start_date=DAY, publication_cutoff=lambda: DAY, data_dir=tmp_path,
            post_request_delay_seconds=1, http_proxy_mode="direct", source_attempts=2,
            daily_sources={"sh": ["baostock", "tencent"]},
            daily_fallback_sources={"sh": list(fallbacks)}, consecutive_failure_limit=3,
            amount_tolerance_cny=amount_tolerance,
        )
        db = SimpleNamespace(
            get_securities=lambda _: [Security(symbol, symbol) for symbol in symbols],
            get_industry_status=lambda scope: dict.fromkeys(scope, "mapped"),
            next_start_dates=lambda scope, _: dict.fromkeys(scope, DAY),
            pending_symbols=lambda _start, _end, scope: scope,
            start_run=lambda *_: "fallback-test",
            save_result=lambda run_id, symbol, primary, secondary, result, *_:
                saved.append((symbol, [primary, secondary], result, False)),
            save_multi_result=lambda run_id, symbol, batches, result, *_:
                saved.append((symbol, batches, result, True)),
            finish_run=lambda run_id, status, summary: summaries.append((status, deepcopy(summary))),
            get_summary=lambda _: {},
        )
        for name, source in [("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                             ("SinaProvider", "sina"), ("SohuProvider", "sohu"),
                             ("EastMoneyProvider", "eastmoney")]:
            monkeypatch.setattr(cli, name, lambda *_, source=source: SimpleNamespace(
                source=source, last_raw_ids=[], close=lambda: None))
        monkeypatch.setattr(cli, "trading_calendar", lambda *_: [DAY])
        monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append({"event": event, **fields}))

        def fetch(_transport, provider, symbol, *_):
            source = provider.source
            calls.append((symbol, source))
            value = values[source]
            if isinstance(value, Exception):
                return None, [{"error": str(value), "retryable": True}], value
            bars = [] if value is None else [Bar(
                DAY, Decimal("10"), Decimal("13"), Decimal("9"), Decimal(value),
                Decimal("100"), Decimal(str((amounts or {}).get(source, "1000"))), True)]
            return Batch(source, symbol, bars, ["raw-" + source], {
                "adjustment": "unadjusted", "source_family": (families or {}).get(source, source),
                "volume_resolution": "1", "amount_resolution": "1"}), [], None

        monkeypatch.setattr(cli, "fetch_source", fetch)
        code = cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
            symbols=None, start=None, end=DAY, refresh=False))
        return SimpleNamespace(code=code, events=events, calls=calls, saved=saved,
                               summary=summaries[-1][1], status=summaries[-1][0])
    return run


def test_agreeing_primary_pair_does_not_fetch_optional_sources(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "10"})
    assert [source for _, source in result.calls] == ["baostock", "tencent"]
    assert result.code == 0 and result.summary["fallback_requests"] == 0
    assert result.saved[0][3] is False


def test_configured_amount_allowance_reaches_primary_validation_without_extra_requests(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "10"},
        amounts={"baostock": "2000000", "tencent": "3000000"}, amount_tolerance=Decimal("1000000"))
    assert result.code == 0
    assert [source for _, source in result.calls] == ["baostock", "tencent"]
    assert result.saved[0][2].field_checks[str(DAY)]["amount"]["status"] == "tolerance_consistent"


def test_configured_amount_allowance_reaches_fallback_validation(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "11", "sohu": "10"},
        amounts={"baostock": "2000000", "tencent": "2500000", "sohu": "3000000"},
        amount_tolerance=Decimal("1000000"))
    assert result.code == 0 and result.saved[0][3] is True
    assert result.saved[0][2].field_checks[str(DAY)]["amount"]["status"] == "tolerance_consistent"


def test_third_source_resolves_and_stops_before_fourth(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "11", "sohu": "10"})
    assert [source for _, source in result.calls] == ["baostock", "tencent", "sohu"]
    assert result.code == 0 and result.summary["fallback_resolved"] == 1
    assert result.summary["retry_symbols"] == result.summary["review_symbols"] == []
    _, batches, checked, multi = result.saved[0]
    assert multi and len(batches) == 3 and checked.verified[0].close == Decimal("10")
    assert checked.field_checks[str(DAY)]["attempted_sources"] == ["baostock", "tencent", "sohu"]


def test_four_sources_without_strict_majority_remain_pending_without_retry_loop(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "11", "sohu": "12", "eastmoney": "10"})
    assert len(result.calls) == 4 and result.code == 2
    assert result.summary["review_symbols"] == ["sh.600001"]
    assert result.summary["retry_symbols"] == []
    assert result.summary["restartable"] is False
    assert not result.saved[0][2].verified


def test_two_missing_sources_can_be_replaced_by_two_available_sources(collect_sources):
    result = collect_sources({"baostock": SourceError("timeout"), "tencent": None,
                              "sohu": "10", "eastmoney": "10"})
    assert len(result.calls) == 4 and result.code == 0
    assert result.summary["fallback_resolved"] == 1
    assert result.summary["retry_symbols"] == []
    checked = result.saved[0][2]
    assert checked.verified and not any(i.severity == "error" for i in checked.issues)
    assert checked.field_checks[str(DAY)]["unavailable_sources"][0]["source"] == "baostock"


def test_optional_source_circuit_breaker_bounds_outage_without_abandoning_market(collect_sources):
    symbols = [f"sh.{600001 + index}" for index in range(6)]
    result = collect_sources({"baostock": "10", "tencent": "11", "sohu": SourceError("timeout"),
                              "eastmoney": SourceError("timeout")}, symbols=symbols)
    assert result.summary["processed"] == 6 and result.summary["unprocessed"] == 0
    assert sum(source == "sohu" for _, source in result.calls) == 3
    assert sum(source == "eastmoney" for _, source in result.calls) == 3
    assert result.summary["disabled_fallback_sources"] == ["eastmoney", "sohu"]
    assert result.summary["retry_symbols"] == []
    assert len(result.summary["review_symbols"]) == 6


def test_fallback_rate_limit_continues_to_independent_fourth_source(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "11",
                              "sohu": SourceError("limited", http_status=429, retry_after="90"),
                              "eastmoney": "10"})
    assert [source for _, source in result.calls] == ["baostock", "tencent", "sohu", "eastmoney"]
    assert result.code == 0 and result.summary["retry_symbols"] == []
    checked = next(event for event in result.events if event["event"] == "security_checked")
    assert checked["failure_details"][0]["failure_scope"] == "source"
    assert checked["failure_details"][0]["price_basis"] == "unadjusted"


@pytest.mark.parametrize("status", [401, 403, 429])
def test_primary_access_failure_can_be_replaced_without_weakening_cross_validation(collect_sources, status):
    result = collect_sources({"baostock": SourceError("refused", http_status=status),
                              "tencent": "10", "sohu": "10"})
    assert [source for _, source in result.calls] == ["baostock", "tencent", "sohu"]
    assert result.code == 0 and result.saved[0][3]
    assert set(result.saved[0][2].field_checks[str(DAY)]["witness_sources"]) == {"tencent", "sohu"}


def test_missing_day_uses_third_source(collect_sources):
    result = collect_sources({"baostock": None, "tencent": "10", "sohu": "10"})
    assert len(result.calls) == 3 and result.code == 0
    assert set(result.saved[0][2].field_checks[str(DAY)]["witness_sources"]) == {"tencent", "sohu"}


def test_correlated_primary_pair_needs_another_upstream_even_when_values_match(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "10", "sohu": "10"},
                              families={"baostock": "shared", "tencent": "shared"})
    assert len(result.calls) == 3 and result.code == 0
    assert result.saved[0][2].field_checks[str(DAY)]["supporting_family_count"] == 2


def test_correlated_pair_without_fallback_cannot_publish(collect_sources):
    result = collect_sources({"baostock": "10", "tencent": "10"}, fallbacks=(),
                              families={"baostock": "shared", "tencent": "shared"})
    assert result.code == 2 and not result.saved[0][2].verified
