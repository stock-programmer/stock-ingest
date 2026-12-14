from datetime import date
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from stock_ingest.models import Bar, Batch
from stock_ingest.providers import ProviderError
from stock_ingest.qfq_extra import (SinaQfqProvider, SohuQfqProvider, apply_sina_qfq_factors,
                                    extra_qfq_providers, parse_sina_qfq_factors,
                                    parse_sohu_qfq)


SYMBOL = "sh.600000"
DAY, EX_DATE = date(2026, 6, 1), date(2026, 7, 16)


def response(rows=None, symbol="sh600000", trailing="\n/* archived opaque comment */"):
    rows = [{"d": "2026-07-16", "f": "1"}, {"d": "1900-01-01", "f": "2"}] if rows is None else rows
    return ("var " + symbol + "qfq=" + json.dumps({"total": len(rows), "data": rows}) + trailing).encode()


def raw(bars=None):
    bars = [Bar(DAY, Decimal("10.01"), Decimal("12"), Decimal("8"), Decimal("10")),
            Bar(EX_DATE, Decimal("5"), Decimal("6"), Decimal("4"), Decimal("5"))] if bars is None else bars
    return Batch("sina", SYMBOL, bars, ["price-archive"], {
        "adjustment": "unadjusted", "requested_start": str(DAY), "requested_end": str(EX_DATE),
        "source_family": "sina", "possible_window_truncation": False})


def test_sina_formula_is_date_effective_and_archives_both_inputs():
    value = apply_sina_qfq_factors(raw(), parse_sina_qfq_factors(response(), SYMBOL), ["factor-archive"])
    assert value.bars[0].open == Decimal("5.01")  # Explicit half-up, not peer fitting.
    assert value.bars[0].close == 5 and value.bars[1].close == 5
    assert value.raw_ids == ["price-archive", "factor-archive"]
    assert value.metadata["factor_raw_ids"] == ["factor-archive"]
    assert value.metadata["price_basis_check"] == "sina_qfq_factor"
    assert value.metadata["requested_start"] == str(DAY)
    assert value.metadata["price_convention"] == "multiplicative"


@pytest.mark.parametrize("body,match", [
    (response(symbol="sz000001"), "identity"),
    (response([]), "unavailable"),
    (response([{"d": "1900-01-01", "f": "0"}]), "positive"),
    (response([{"d": "1900-01-01", "f": "NaN"}]), "Non-finite"),
    (response([{"d": "1900-01-01", "f": "2"}]), "normalized"),
    (response([{"d": "1900-01-01", "f": "1"}, {"d": "1900-01-01", "f": "1"}]), "unique"),
    (response(trailing=";alert('x')"), "trailing"),
])
def test_invalid_or_wrong_security_factors_never_become_raw_qfq(body, match):
    with pytest.raises(ProviderError, match=match):
        parse_sina_qfq_factors(body, SYMBOL)


def test_missing_early_factor_or_evidence_is_an_error():
    factors = parse_sina_qfq_factors(response([{"d": "2026-07-16", "f": "1"}]), SYMBOL)
    with pytest.raises(ProviderError, match="effective"):
        apply_sina_qfq_factors(raw(), factors, ["factor"])
    with pytest.raises(ProviderError, match="archived"):
        apply_sina_qfq_factors(raw(), factors, [])


def test_provider_uses_one_shared_transport_and_preserves_explicit_basis(monkeypatch):
    calls = []

    def get(url, params=None, headers=None):
        calls.append(url)
        return response(), "factor"

    provider = SinaQfqProvider(SimpleNamespace(get=get))
    monkeypatch.setattr(provider.raw_provider, "fetch", lambda *args: raw())
    received = provider.fetch(SYMBOL, DAY, EX_DATE)
    assert calls == ["https://finance.sina.com.cn/realstock/company/sh600000/qfq.js"]
    assert received.metadata["adjustment"] == "qfq"
    assert received.raw_ids == ["price-archive", "factor"]


def test_beijing_factors_require_beijing_identity():
    parsed = parse_sina_qfq_factors(response(symbol="bj920000"), "bj.920000")
    assert parsed[-1] == (EX_DATE, Decimal("1"))


def sohu_response(**overrides):
    payload = {"status": 0, "type": "quote_day", "dividend": [{"code": "cn_600000"}],
               "dataBasic": [["20260601", "99", "99", "99", "99"]],
               "dataDiv": [["20260716", "5", "5", "6", "4"],
                           ["20260601", "-0.015", "0", "0.01", "-0.02"],
                           ["20260529", "1", "1", "1", "1"]]}
    payload.update(overrides)
    return ("quote_d_dividend(" + json.dumps(payload) + ")").encode()


def test_sohu_selects_only_explicit_qfq_series_and_keeps_negative_prices():
    batch = parse_sohu_qfq(sohu_response(), SYMBOL, DAY, EX_DATE, ["archive"])
    assert len(batch.bars) == 2
    assert batch.bars[0] == Bar(DAY, Decimal("-0.02"), Decimal("0.01"), Decimal("-0.02"), Decimal("0"))
    assert batch.raw_ids == ["archive"]
    assert batch.metadata["price_basis_check"] == "sohu_qfq_contract"
    assert batch.metadata["response_series"] == "dataDiv"
    assert batch.metadata["identity_check"] == "response_dividend_cn_code"
    assert batch.metadata["requested_start"] == str(DAY)
    assert batch.metadata["returned_rows"] == 3
    assert batch.metadata["out_of_range_rows"] == 1
    assert batch.metadata["possible_window_truncation"] is False


@pytest.mark.parametrize("overrides,match", [
    ({"status": 1}, "status"),
    ({"status": False}, "status"),
    ({"type": "quote_week"}, "series type"),
    ({"dataDiv": None}, "raw fallback"),
    ({"dividend": [{"code": "cn_000001"}]}, "identity mismatch"),
    ({"dividend": None}, "identity evidence"),
    ({"dataDiv": [["20260601", "1", "1", "0", "2"]]}, "ordering"),
    ({"dataDiv": [["20260601", "NaN", "1", "1", "1"]]}, "Non-finite"),
    ({"dataDiv": [["20260601", "1", "1", "1", "1"]] * 2}, "duplicate"),
    ({"dataDiv": [["2026-06-01", "1", "1", "1", "1"]]}, "malformed"),
])
def test_sohu_rejects_invalid_basis_identity_or_prices(overrides, match):
    with pytest.raises(ProviderError, match=match):
        parse_sohu_qfq(sohu_response(**overrides), SYMBOL, DAY, EX_DATE, ["archive"])


@pytest.mark.parametrize("body,match", [
    (b"quote_d({})", "callback"),
    (b"quote_d_dividend({})", "status"),
    (sohu_response() + b";alert('x')", "trailing"),
])
def test_sohu_jsonp_is_data_only(body, match):
    with pytest.raises(ProviderError, match=match):
        parse_sohu_qfq(body, SYMBOL, DAY, EX_DATE, ["archive"])


@pytest.mark.parametrize("symbol", ["sh.600000", "sz.000001", "bj.920000"])
def test_sohu_provider_request_identity_and_shared_transport(symbol):
    calls = []

    def get(url, params=None, headers=None):
        calls.append((url, headers))
        return sohu_response(dividend=[{"code": "cn_" + symbol[3:]}]), "archive"

    batch = SohuQfqProvider(SimpleNamespace(get=get)).fetch(symbol, DAY, EX_DATE)
    code = symbol[3:]
    assert calls[0][0] == f"https://hq.stock.sohu.com/mkline/cn/{code[3:]}/cn_{code}-10_2.html"
    assert batch.symbol == symbol and batch.source == "sohu"
    assert batch.metadata["identity_code"] == "cn_" + code
    assert batch.metadata["requested_adjust"] == "qfq"


def test_sohu_no_dividend_still_requires_qfq_array_without_invented_echo():
    batch = parse_sohu_qfq(sohu_response(dividend=[]), SYMBOL, DAY, EX_DATE, ["archive"])
    assert batch.metadata["identity_check"] == "request_url_cn_code"
    empty = parse_sohu_qfq(sohu_response(dataDiv=[], dividend=[]), SYMBOL, DAY, EX_DATE, ["archive"])
    assert empty.bars == []  # Calendar validation, never raw dataBasic or inferred suspension.


def test_extra_registry_shares_transport_for_all_providers():
    transport = SimpleNamespace()
    providers = extra_qfq_providers(transport)
    assert set(providers) == {"sina", "baostock", "sohu"}
    assert all(provider.transport is transport for provider in providers.values())
