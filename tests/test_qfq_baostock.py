"""BaoStock QFQ contracts and SDK lifecycle without live market requests."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
import base64
import json
from types import SimpleNamespace

import pytest

import stock_ingest.providers as sdk_provider
from stock_ingest.providers import ProviderError
from stock_ingest.qfq_baostock import BaoStockQfqProvider, parse_baostock_qfq


START, END = date(2026, 6, 1), date(2026, 6, 2)
SYMBOL = "sh.600000"


def row(**changes):
    return {"date": "2026-06-01", "code": SYMBOL, "adjustflag": "2", "tradestatus": "1",
            "open": "8.8850000000", "high": "8.9950000000", "low": "8.8750000000",
            "close": "8.8995468400", "volume": "10000", "amount": "89000.1234", **changes}


def test_display_rounding_is_explicit_and_preserves_unrounded_input():
    original = row()
    evidence = deepcopy(original)
    raw_ids = ["raw-login", "raw-query"]
    batch = parse_baostock_qfq([original], SYMBOL, START, END, raw_ids)
    bar = batch.bars[0]
    assert (bar.open, bar.high, bar.low, bar.close) == tuple(map(Decimal, ["8.89", "9.00", "8.88", "8.90"]))
    assert all(value.as_tuple().exponent == -2 for value in (bar.open, bar.high, bar.low, bar.close))
    assert original == evidence
    raw_ids.append("later-logout")
    assert batch.raw_ids == ["raw-login", "raw-query"]
    assert batch.source == "baostock" and batch.symbol == SYMBOL
    assert bar.volume is None and bar.amount is None and bar.is_trading is True
    assert batch.metadata["adjustment"] == "qfq"
    assert batch.metadata["source_family"] == "baostock"
    assert batch.metadata["price_basis_check"] == "each_row_adjustflag_2"
    assert batch.metadata["requested_adjustflag"] == "2"
    assert batch.metadata["price_resolution"] == "0.01"
    assert batch.metadata["rounding"] == "ROUND_HALF_UP"
    assert batch.metadata["price_convention"] == "multiplicative"
    assert batch.metadata["original_price_values"] == "raw_response_archive"


@pytest.mark.parametrize("field,value", [
    ("code", "sz.000001"), ("adjustflag", "3"), ("adjustflag", "1"), ("adjustflag", None),
    ("tradestatus", "unknown"), ("tradestatus", None), ("close", "NaN"),
    ("close", "Infinity"), ("close", None), ("date", "2026-02-30"),
])
def test_invalid_identity_basis_status_or_number_is_rejected(field, value):
    with pytest.raises(ProviderError):
        parse_baostock_qfq([row(**{field: value})], SYMBOL, START, END, ["raw"])


def test_rounding_cannot_hide_invalid_original_ohlc_order():
    with pytest.raises(ProviderError, match="high-precision OHLC"):
        parse_baostock_qfq([row(open="8.899", high="8.895", low="8.89", close="8.894")],
                           SYMBOL, START, END, ["raw"])


def test_suspended_row_is_explicit_evidence_and_never_a_price_bar():
    suspended = row(tradestatus="0", open="", high="", low="", close="", volume="0", amount="")
    batch = parse_baostock_qfq([suspended, row(date="2026-06-02")], SYMBOL, START, END, ["raw"])
    assert [bar.date for bar in batch.bars] == [END]
    assert batch.metadata["suspended_dates"] == ["2026-06-01"]
    assert batch.metadata["source_suspensions"] == [
        {"date": "2026-06-01", "tradestatus": "0", "volume": "0", "amount": None}]
    assert batch.metadata["returned_rows"] == 2


@pytest.mark.parametrize("field,value", [("volume", "1"), ("amount", "1"),
                                         ("volume", "-1"), ("amount", "NaN")])
def test_suspension_with_contradictory_activity_is_rejected(field, value):
    with pytest.raises(ProviderError):
        parse_baostock_qfq([row(**{"tradestatus": "0", "volume": "0", "amount": "0", field: value})],
                           SYMBOL, START, END, ["raw"])


def test_empty_response_does_not_invent_suspension_or_prices():
    batch = parse_baostock_qfq([], SYMBOL, START, END, ["raw"])
    assert not batch.bars and not batch.metadata["suspended_dates"]
    assert batch.metadata["returned_rows"] == 0
    assert batch.metadata["requested_start"] == str(START)
    assert batch.metadata["requested_end"] == str(END)


def test_duplicate_suspension_rows_are_not_silently_deduplicated():
    suspended = row(tradestatus="0", volume="0", amount="0")
    with pytest.raises(ProviderError, match="duplicate date"):
        parse_baostock_qfq([suspended, suspended], SYMBOL, START, END, ["raw"])


def test_outside_dates_remain_visible_in_metadata_without_becoming_price_bars():
    batch = parse_baostock_qfq([row(date="2026-05-29"), row()], SYMBOL, START, END, ["raw"])
    assert [bar.date for bar in batch.bars] == [START]
    assert batch.metadata["out_of_range_rows"] == 1
    assert batch.metadata["returned_start"] == "2026-05-29"


def test_beijing_is_refused_before_any_sdk_or_transport_call():
    provider = BaoStockQfqProvider(SimpleNamespace(timeout_seconds=1))
    provider._execute = lambda *args: pytest.fail("Unsupported exchange must not make a request")
    with pytest.raises(ProviderError, match="Beijing"):
        provider.fetch("bj.920002", START, END)


@pytest.mark.parametrize("symbol", ["sh.600000", "sz.000001"])
def test_fetch_uses_direct_daily_adjustflag_2_and_keeps_every_raw_id(symbol):
    provider = BaoStockQfqProvider(SimpleNamespace(timeout_seconds=1))
    calls = []

    class Result:
        error_code = "0"
        error_msg = ""
        fields = provider.fields.split(",")
        index = 0
        def next(self):
            self.index += 1
            return self.index == 1
        def get_row_data(self):
            values = row(code=symbol)
            return [values[field] for field in self.fields]

    def query(code, fields, **kwargs):
        calls.append((code, fields, kwargs))
        return Result()

    def execute(operation, params, fn):
        assert operation == "qfq_daily" and params["adjustflag"] == "2"
        provider.last_raw_ids = ["login-raw", "query-page-1", "query-page-2"]
        return fn(SimpleNamespace(query_history_k_data_plus=query))

    provider._execute = execute
    batch = provider.fetch(symbol, START, END)
    assert batch.raw_ids == ["login-raw", "query-page-1", "query-page-2"]
    assert calls == [(symbol, provider.fields, {"start_date": str(START), "end_date": str(END),
                                             "frequency": "d", "adjustflag": "2"})]


def sdk_fixture(monkeypatch, *, fail_second_page=False):
    constants = SimpleNamespace(MESSAGE_HEADER_LENGTH=21, COMPRESSED_MESSAGE_TYPE_TUPLE=("96",),
                                BAOSTOCK_SERVER_IP="unused.test", BAOSTOCK_SERVER_PORT=10030)
    context = SimpleNamespace(default_socket="previous-sdk-socket")
    original_send = lambda *args: pytest.fail("Ungated SDK send is forbidden")
    original_connect = lambda *args: pytest.fail("Ungated SDK connect is forbidden")
    socket_util = SimpleNamespace(send_msg=original_send,
                                  SocketUtil=type("SDKSocket", (), {"connect": original_connect}))
    closed = []
    fake_socket = SimpleNamespace(close=lambda: closed.append(True))

    def send(method, page="1"):
        socket_util.send_msg("x" * 21 + f"{method}\x01anonymous\x01{page}\x012000")

    def login():
        socket_util.SocketUtil().connect("0")
        send("login")
        return SimpleNamespace(error_code="0")

    class Result:
        error_code = "0"
        error_msg = ""
        fields = BaoStockQfqProvider.fields.split(",")
        index = 0
        def next(self):
            self.index += 1
            if self.index == 2:
                send("query_history_k_data_plus", "2")
                if fail_second_page:
                    self.error_code, self.error_msg = "10002007", "second page failed"
                    return False
            return self.index <= 2
        def get_row_data(self):
            values = row(date=str(START if self.index == 1 else END))
            return [values[field] for field in self.fields]

    def query(symbol, fields, **kwargs):
        assert kwargs["adjustflag"] == "2"
        assert symbol == SYMBOL and fields == BaoStockQfqProvider.fields
        send("query_history_k_data_plus")
        return Result()

    sdk = SimpleNamespace(login=login, query_history_k_data_plus=query,
                          logout=lambda: (send("logout"), SimpleNamespace(error_code="0"))[1])
    modules = {"baostock": sdk, "baostock.util.socketutil": socket_util,
               "baostock.common.context": context, "baostock.common.contants": constants}
    original_import = sdk_provider.importlib.import_module
    monkeypatch.setattr(sdk_provider.importlib, "import_module", lambda name:
                        modules[name] if name in modules else original_import(name))
    monkeypatch.setattr(sdk_provider.socket, "create_connection", lambda *args, **kwargs: fake_socket)
    raw_precision = json.dumps([row(), row(date=str(END))])
    monkeypatch.setattr(sdk_provider, "_read_baostock_wire", lambda *args:
                        {"wire_base64": base64.b64encode(raw_precision.encode()).decode(), "decoded": raw_precision})

    class Transport:
        timeout_seconds = 1
        def __init__(self):
            self.calls, self.archive = [], {}
        def call(self, source, operation, params, fn):
            self.calls.append((source, operation, dict(params)))
            raw_id = f"raw-{len(self.calls)}"
            self.archive[raw_id] = fn()
            return self.archive[raw_id], raw_id

    return Transport(), context, socket_util, original_send, original_connect, closed


def test_login_query_pages_logout_use_existing_shared_transport_and_archive(monkeypatch):
    transport, context, socket_util, original_send, original_connect, closed = sdk_fixture(monkeypatch)
    provider = BaoStockQfqProvider(transport)
    batch = provider.fetch(SYMBOL, START, END)
    assert len(batch.bars) == 2
    assert batch.raw_ids == ["raw-1", "raw-2", "raw-3"]
    assert "8.8995468400" in transport.archive["raw-2"]["decoded"]
    assert batch.bars[0].close == Decimal("8.90")
    provider.close()
    provider.close()
    assert [call[1] for call in transport.calls] == [
        "login", "query_history_k_data_plus", "query_history_k_data_plus", "logout"]
    assert transport.calls[1][2]["adjustflag"] == "2"
    assert transport.calls[2][2]["page"] == "2"
    assert transport.calls[0][2] == transport.calls[-1][2] == {}
    assert socket_util.send_msg is original_send
    assert socket_util.SocketUtil.connect is original_connect
    assert context.default_socket == "previous-sdk-socket"
    assert closed == [True]
    assert provider._socket is None and provider._logged_in is False
    assert batch.raw_ids == ["raw-1", "raw-2", "raw-3"]


def test_page_failure_rejects_partial_prices_and_retains_evidence(monkeypatch):
    transport, context, socket_util, original_send, original_connect, closed = sdk_fixture(
        monkeypatch, fail_second_page=True)
    provider = BaoStockQfqProvider(transport)
    with pytest.raises(ProviderError, match="second page failed"):
        provider.fetch(SYMBOL, START, END)
    assert provider.last_raw_ids == ["raw-1", "raw-2", "raw-3"]
    assert closed == [True] and provider._logged_in is False
    assert socket_util.send_msg is original_send
    assert socket_util.SocketUtil.connect is original_connect
    assert context.default_socket == "previous-sdk-socket"
