"""Contract and bounded-request tests for dispute-only daily sources."""
from __future__ import annotations

import copy
import json
from datetime import date
from decimal import Decimal

import pytest

from stock_ingest.providers import (
    EastMoneyProvider, ProviderError, SohuProvider, parse_baostock,
    parse_eastmoney, parse_sohu,
)


START, END = date(2026, 6, 1), date(2026, 9, 30)


def em_payload(code="600000", market=1):
    return {"rc": 0, "data": {"code": code, "market": market, "klines": [
        "2026-06-01,10.00,10.20,10.30,9.90,12345,12591300.25,4,2,0.2,1.0"]}}


def sohu_payload(code="600000", day="2026-06-01"):
    return [{"status": 0, "code": f"cn_{code}", "hq": [
        [day, "10.00", "10.20", "0.20", "2.00%", "9.90", "10.30",
         "12345", "1259.13", "1.00%", "20"]]}]


class RecordedTransport:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    def get(self, url, params=None, headers=None):
        self.calls.append((url, params, headers))
        response = next(self.responses)
        if isinstance(response, Exception):
            raise response
        return json.dumps(response).encode(), f"raw-{len(self.calls)}"


@pytest.mark.parametrize("symbol,market", [("sh.600000", 1), ("sz.000001", 0), ("bj.920002", 0)])
def test_eastmoney_normalizes_market_identity_and_units(symbol, market):
    batch = parse_eastmoney(em_payload(symbol[3:], market), symbol, START, END, ["raw-em"])
    bar = batch.bars[0]
    assert (bar.open, bar.high, bar.low, bar.close) == tuple(map(Decimal, ("10", "10.3", "9.9", "10.2")))
    assert bar.volume == Decimal("1234500")
    assert bar.amount == Decimal("12591300.25")
    assert bar.is_trading is None
    assert batch.metadata["volume_resolution"] == "100"
    assert batch.metadata["amount_resolution"] == "0.01"
    assert batch.metadata["source_family"] == "eastmoney"
    assert batch.metadata["adjustment"] == "unadjusted"
    assert batch.raw_ids == ["raw-em"]


@pytest.mark.parametrize("payload", [None, {}, {"rc": 1}, {"rc": 0, "data": None},
                                      em_payload("600001"), em_payload("600000", 0)])
def test_eastmoney_rejects_error_or_wrong_identity(payload):
    with pytest.raises(ProviderError):
        parse_eastmoney(payload, "sh.600000", START, END)


@pytest.mark.parametrize("row", [None, "2026-06-01,10", "2026-06-01,10,10,10,10,NaN,100",
                                  "2026-06-01,10,10,10,10,100,--"])
def test_eastmoney_malformed_rows_are_not_empty_success(row):
    payload = em_payload()
    payload["data"]["klines"] = [row]
    with pytest.raises(ProviderError):
        parse_eastmoney(payload, "sh.600000", START, END)


@pytest.mark.parametrize("symbol,secid", [("sh.600000", "1.600000"), ("sz.000001", "0.000001"),
                                        ("bj.920002", "0.920002")])
def test_eastmoney_fetch_archives_once_and_explicitly_requests_unadjusted_daily(symbol, secid):
    transport = RecordedTransport([em_payload(symbol[3:], int(secid[0]))])
    batch = EastMoneyProvider(transport).fetch(symbol, START, END)
    assert len(transport.calls) == 1
    params = transport.calls[0][1]
    assert (params["secid"], params["fqt"], params["klt"], params["beg"], params["end"]) == (
        secid, "0", "101", "20260601", "20260930")
    assert batch.raw_ids == ["raw-1"]


def test_sohu_normalizes_units_and_does_not_add_after_hours_volume():
    batch = parse_sohu(sohu_payload(), "sh.600000", START, END, ["raw-sohu"])
    bar = batch.bars[0]
    assert (bar.open, bar.high, bar.low, bar.close) == tuple(map(Decimal, ("10", "10.3", "9.9", "10.2")))
    assert bar.volume == Decimal("1234500")
    assert bar.amount == Decimal("12591300")
    assert bar.is_trading is None
    assert batch.metadata["source_family"] == "sohu"
    assert batch.metadata["volume_resolution"] == batch.metadata["amount_resolution"] == "100"
    assert batch.raw_ids == ["raw-sohu"]


@pytest.mark.parametrize("payload", [None, {}, [], [{"status": 1}], sohu_payload("600001"),
                                      sohu_payload() + sohu_payload()])
def test_sohu_rejects_unsuccessful_or_ambiguous_security(payload):
    with pytest.raises(ProviderError):
        parse_sohu(payload, "sh.600000", START, END)


@pytest.mark.parametrize("row", [None, ["2026-06-01", "10"],
                                  ["2026-06-01", "10", "10", "0", "0", "10", "10", "--", "1"]])
def test_sohu_malformed_rows_are_not_accepted(row):
    payload = sohu_payload()
    payload[0]["hq"] = [row]
    with pytest.raises(ProviderError):
        parse_sohu(payload, "sh.600000", START, END)


def test_sohu_chunks_dates_to_avoid_100_row_truncation_and_retains_each_raw_id():
    transport = RecordedTransport([sohu_payload(), sohu_payload(day="2026-09-10")])
    batch = SohuProvider(transport).fetch("sh.600000", START, END)
    assert len(transport.calls) == 2
    windows = [(call[1]["start"], call[1]["end"]) for call in transport.calls]
    assert windows == [("20260601", "20260907"), ("20260908", "20260930")]
    assert all(call[1]["period"] == "d" and call[1]["stat"] == "0" for call in transport.calls)
    assert batch.raw_ids == ["raw-1", "raw-2"]
    assert [bar.date for bar in batch.bars] == [START, date(2026, 9, 10)]
    assert batch.metadata["requested_start"] == START.isoformat()
    assert batch.metadata["requested_end"] == END.isoformat()
    assert len(batch.metadata["request_windows"]) == 2


def test_sohu_beijing_refused_without_network():
    transport = RecordedTransport([])
    with pytest.raises(ProviderError, match="Beijing"):
        SohuProvider(transport).fetch("bj.920002", START, END)
    assert not transport.calls


@pytest.mark.parametrize("provider", [EastMoneyProvider, SohuProvider])
def test_fallback_providers_never_retry_internally(provider):
    transport = RecordedTransport([ConnectionError("EOF")])
    with pytest.raises(ConnectionError, match="EOF"):
        provider(transport).fetch("sh.600000", START, END)
    assert len(transport.calls) == 1


def test_sohu_later_window_failure_does_not_return_partial_success():
    transport = RecordedTransport([sohu_payload(), ConnectionError("EOF")])
    with pytest.raises(ConnectionError):
        SohuProvider(transport).fetch("sh.600000", START, END)
    assert len(transport.calls) == 2


def test_sohu_response_cap_is_not_certified_as_complete():
    payload = sohu_payload()
    payload[0]["hq"] *= 100
    transport = RecordedTransport([payload])
    with pytest.raises(ProviderError, match="truncation"):
        SohuProvider(transport).fetch("sh.600000", START, START)
    assert len(transport.calls) == 1


@pytest.mark.parametrize("parser,payload", [(parse_eastmoney, em_payload()), (parse_sohu, sohu_payload())])
def test_fallback_parsers_preserve_duplicates_for_validation(parser, payload):
    payload = copy.deepcopy(payload)
    rows = payload["data"]["klines"] if parser is parse_eastmoney else payload[0]["hq"]
    rows.append(copy.deepcopy(rows[0]))
    batch = parser(payload, "sh.600000", START, END)
    assert len(batch.bars) == 2


@pytest.mark.parametrize("field", ["volume", "amount"])
@pytest.mark.parametrize("value", [None, ""])
def test_baostock_explicit_suspension_keeps_missing_activity_as_none(field, value):
    row = {"date": "2026-06-01", "code": "sh.600000", "adjustflag": "3", "tradestatus": "0",
           "open": "10", "close": "10", "high": "10", "low": "10", "volume": "0", "amount": "0"}
    row[field] = value
    batch = parse_baostock([row], "sh.600000", START, END)
    assert getattr(batch.bars[0], field) is None
    assert batch.bars[0].is_trading is False
    row["tradestatus"] = "1"
    with pytest.raises(ProviderError):
        parse_baostock([row], "sh.600000", START, END)


def test_baostock_suspension_does_not_hide_invalid_activity_or_price():
    row = {"date": "2026-06-01", "code": "sh.600000", "adjustflag": "3", "tradestatus": "0",
           "open": "10", "close": "10", "high": "10", "low": "10", "volume": "NaN", "amount": "0"}
    with pytest.raises(ProviderError):
        parse_baostock([row], "sh.600000", START, END)
    row.update(volume="", open="")
    with pytest.raises(ProviderError, match="open"):
        parse_baostock([row], "sh.600000", START, END)


def test_baostock_suspension_with_empty_volume_and_amount():
    # A suspension must not make the entire batch unparseable.
    row = dict(zip("date code open high low close volume amount adjustflag tradestatus".split(),
                   ["2026-08-25", "sh.600165", "3.2700", "3.2700", "3.2700", "3.2700",
                    "", "", "3", "0"]))
    batch = parse_baostock([row], "sh.600165", START, END)
    assert batch.bars[0].is_trading is False
    assert batch.bars[0].volume is batch.bars[0].amount is None
    assert batch.bars[0].close == Decimal("3.2700")
    row["amount"] = "100"
    with pytest.raises(ProviderError, match="positive counterevidence"):
        parse_baostock([row], "sh.600165", START, END)
