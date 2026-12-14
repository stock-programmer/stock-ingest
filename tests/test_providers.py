"""Offline regression tests using synthetic daily quotes in each source format."""
from __future__ import annotations

import base64
import zlib
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest.providers import (
    BaoStockProvider, ProviderError, SinaProvider, TencentProvider,
    _read_baostock_wire, parse_baostock, parse_sina, parse_tencent,
)


START, END = date(2026, 6, 1), date(2026, 9, 30)
# A fixed 86-session window, including five sessions from September 23.
DAYS = [
    day.isoformat()
    for day in (START + timedelta(days=i) for i in range((END - START).days + 1))
    if day.weekday() < 5 and day not in {date(2026, 6, 19), date(2026, 9, 25)}
]


def bao_row(day, symbol="sh.600519"):
    return {"date": day, "code": symbol, "adjustflag": "3", "tradestatus": "1",
            "open": "10.00", "high": "11.00", "low": "9.50", "close": "10.25",
            "volume": "12347", "amount": "123456.7890"}


def tencent_record(symbol="sh.600519", volume="123"):
    key = symbol.replace(".", "")
    days = [[day, "10.00", "10.25", "11.00", "9.50", volume, {}, "0", "12.35"]
            for day in ["2026-05-29", *DAYS]]
    return {"code": 0, "data": {key: {"day": days, "qt": {key: ["1", "测试股份", symbol[3:]]}}}}


def sina_rows():
    return [{"day": day, "open": "10", "high": "11", "low": "9.5",
             "close": "10.25", "volume": "12347"} for day in DAYS[-5:]]


def test_baostock_tencent_86_day_ohlc_match():
    bao = parse_baostock([bao_row(day) for day in DAYS], "sh.600519", START, END, ["bao-raw"])
    tx = parse_tencent(tencent_record(), "sh.600519", START, END, ["tx-raw"])
    assert len(bao.bars) == len(tx.bars) == 86
    assert [(b.date, b.open, b.high, b.low, b.close) for b in bao.bars] == [
        (b.date, b.open, b.high, b.low, b.close) for b in tx.bars]
    assert bao.bars[0].amount == Decimal("123456.7890")
    assert bao.bars[0].volume == Decimal("12347")
    assert tx.metadata["out_of_range_rows"] == 1
    assert tx.raw_ids == ["tx-raw"]
    assert bao.metadata["adjustment"] == "unadjusted"


@pytest.mark.parametrize("canonical", ["sh.600519", "sz.000001"])
def test_shanghai_shenzhen_sina_tencent_prices(canonical):
    tx = parse_tencent(tencent_record(canonical), canonical, date(2026, 9, 23), END)
    sina = parse_sina(sina_rows(), canonical, date(2026, 9, 23), END)
    assert len(sina.bars) == len(tx.bars) == 5
    assert [(b.date, b.open, b.high, b.low, b.close) for b in sina.bars] == [
        (b.date, b.open, b.high, b.low, b.close) for b in tx.bars]
    assert sina.bars[0].amount is None
    assert sina.metadata["identity_check"] == "request_bound_no_response_symbol"


def test_beijing_conversion_preserves_source_precision():
    tx = parse_tencent(tencent_record("bj.920002"), "bj.920002", date(2026, 9, 23), END)
    sina = parse_sina(sina_rows(), "bj.920002", date(2026, 9, 23), END)
    assert tx.bars[0].volume == Decimal("12300")
    assert sina.bars[0].volume == Decimal("12347")
    assert tx.bars[0].amount == Decimal("123500")
    assert tx.metadata["volume_resolution"] == "100"
    assert tx.metadata["amount_resolution"] == "100"


def test_star_board_86_days_use_share_contract_without_multiplier():
    symbol = "sh.688981"
    tx = parse_tencent(tencent_record(symbol, volume="12347"), symbol, START, END, ["tx-raw"])
    bao = parse_baostock([bao_row(day, symbol) for day in DAYS], symbol, START, END, ["bao-raw"])
    assert len(tx.bars) == len(bao.bars) == 86
    assert tx.metadata["source_volume_unit"] == "share"
    assert tx.metadata["volume_resolution"] == "1"
    assert tx.bars[0].volume == Decimal("12347")
    assert [(b.date, b.open, b.high, b.low, b.close, b.volume) for b in tx.bars] == [
        (b.date, b.open, b.high, b.low, b.close, b.volume) for b in bao.bars]
    from stock_ingest.models import Security
    from stock_ingest.validation import verify
    result = verify(Security("sh.688981", "中芯国际"), bao, tx,
                    [b.date for b in bao.bars], START, END)
    assert len(result.verified) == 86
    assert not [issue for issue in result.issues if issue.severity == "error"]


def test_tencent_ping_an_is_a_stock_not_sz000_index_unit_heuristic():
    payload = tencent_record("sz.000001")
    parsed = parse_tencent(payload, "sz.000001", START, END)
    original = next(row for row in payload["data"]["sz000001"]["day"] if row[0] == parsed.bars[0].date.isoformat())
    assert parsed.metadata["source_volume_unit"] == "hand_100_shares"
    assert parsed.bars[0].volume == Decimal(original[5]) * 100


def test_tencent_unestablished_board_volume_unit_is_not_guessed():
    payload = {"code": 0, "data": {"sh689009": {"day": [[
        "2026-06-01", "10", "10", "10", "10", "100", {}, "0", "0.1"
    ]]}}}
    parsed = parse_tencent(payload, "sh.689009", START, END)
    assert parsed.bars[0].volume is None
    assert parsed.metadata["source_volume_unit"] == "unknown"
    assert parsed.metadata["volume_resolution"] is None


@pytest.mark.parametrize("field,value", [("code", "sh.600000"), ("adjustflag", "1"),
                                         ("tradestatus", "unknown"), ("close", "NaN"),
                                         ("open", "--"), ("high", None)])
def test_baostock_rejects_wrong_identity_basis_status_and_invalid_numbers(field, value):
    row = bao_row(DAYS[0])
    row[field] = value
    with pytest.raises(ProviderError):
        parse_baostock([row], "sh.600519", START, END)


def test_tencent_rejects_adjusted_only_response():
    payload = tencent_record()
    record = payload["data"]["sh600519"]
    record["qfqday"] = record.pop("day")
    with pytest.raises(ProviderError, match="unadjusted"):
        parse_tencent(payload, "sh.600519", START, END)


def test_tencent_wrong_response_security_is_fatal():
    with pytest.raises(ProviderError):
        parse_tencent(tencent_record(), "sz.000001", START, END)


def test_duplicates_are_not_silently_deduplicated_and_outside_values_not_normalized():
    row = bao_row(DAYS[0])
    outside = dict(row, date="2026-05-29", open="irrelevant-out-of-scope")
    batch = parse_baostock([outside, row, row], "sh.600519", START, END)
    assert len(batch.bars) == 2
    assert batch.bars[0] == batch.bars[1]
    assert batch.metadata["out_of_range_rows"] == 1


@pytest.mark.parametrize("payload", [None, {"__ERROR": "invalid request"}, "bad response"])
def test_sina_error_payload_is_not_empty_success(payload):
    with pytest.raises(ProviderError):
        parse_sina(payload, "bj.920002", START, END)


def test_recent_endpoint_refuses_silent_window_truncation():
    class Transport:
        def get(self, *args, **kwargs):
            pytest.fail("An unsupported window must be rejected before the request")
    for provider in [TencentProvider(Transport()), SinaProvider(Transport())]:
        with pytest.raises(ProviderError, match="truncation"):
            provider.fetch("sh.600519", date(2000, 1, 1), END)


def test_baostock_beijing_refused_without_network():
    with pytest.raises(ProviderError, match="Beijing"):
        BaoStockProvider(SimpleNamespace(timeout_seconds=1)).fetch("bj.920002", START, END)


class FakeSocket:
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.recv_count = 0
        self.sent = []

    def settimeout(self, value):
        assert value > 0

    def sendall(self, value):
        self.sent.append(value)

    def recv(self, _size):
        self.recv_count += 1
        return next(self.chunks, b"")


def test_baostock_eof_fails_immediately_instead_of_sdk_infinite_loop():
    sock = FakeSocket([b""])
    with pytest.raises(ConnectionError, match="closed"):
        _read_baostock_wire(sock, "request", 0.1, 21, ("96",))
    assert sock.recv_count == 1
    assert sock.sent == [b"request\n"]


def test_baostock_raw_compressed_bytes_preserved_and_message_decoded():
    compressed = zlib.compress(b"response body\n")
    header = f"version\x0196\x01{len(compressed):010d}\x01".encode()
    wire = header + compressed + b"<![CDATA[]]>\n"
    sock = FakeSocket([wire[:7], wire[7:]])
    result = _read_baostock_wire(sock, "request", 1, len(header), ("96",))
    assert base64.b64decode(result["wire_base64"]) == wire
    assert result["decoded"] == header.decode() + "response body\n"


def test_baostock_partial_eof_attaches_received_wire_only():
    partial = b"partial response"
    sock = FakeSocket([partial, b""])
    with pytest.raises(ConnectionError) as caught:
        _read_baostock_wire(sock, "login with secret request credentials", 1, 21, ("96",))
    assert caught.value.raw_body == partial
    assert b"credentials" not in caught.value.raw_body
    assert sock.recv_count == 2


def test_baostock_malformed_compressed_body_attaches_complete_wire():
    body = b"not-valid-zlib"
    header = f"version\x0196\x01{len(body):010d}\x01".encode()
    wire = header + body + b"<![CDATA[]]>\n"
    sock = FakeSocket([wire])
    with pytest.raises(ProviderError, match="Invalid BaoStock compressed body") as caught:
        _read_baostock_wire(sock, "request", 1, len(header), ("96",))
    assert caught.value.raw_body == wire


def test_pagination_error_cannot_publish_partial_rows():
    class BrokenSecondPage:
        error_code = "0"
        error_msg = ""
        fields = ["date"]
        count = 0
        def next(self):
            self.count += 1
            if self.count == 1:
                return True
            self.error_code = "10002007"
            self.error_msg = "page failed"
            return False
        def get_row_data(self):
            return ["2026-06-01"]
    with pytest.raises(ProviderError, match="page failed"):
        BaoStockProvider._rows(BrokenSecondPage())


def test_calendar_requires_every_calendar_date_not_just_trading_rows():
    provider = BaoStockProvider(SimpleNamespace(timeout_seconds=1))
    provider._execute = lambda *args: [{"calendar_date": "2026-06-01", "is_trading_day": "1"}]
    with pytest.raises(ProviderError, match="incomplete"):
        provider.trading_dates(date(2026, 6, 1), date(2026, 6, 2))


def test_sdk_login_query_pages_logout_each_use_shared_transport_call(monkeypatch):
    import stock_ingest.providers as providers

    constants = SimpleNamespace(MESSAGE_HEADER_LENGTH=21, COMPRESSED_MESSAGE_TYPE_TUPLE=("96",),
                                BAOSTOCK_SERVER_IP="unused.test", BAOSTOCK_SERVER_PORT=10030)
    context = SimpleNamespace(default_socket="previous-sdk-socket")
    original_send = lambda message: pytest.fail("Unpaced SDK sender must never be used")
    original_connect = lambda self, api_key: pytest.fail("Unbounded SDK connect must never be used")
    socket_util = SimpleNamespace(send_msg=original_send,
                                  SocketUtil=type("SDKSocket", (), {"connect": original_connect}))

    def send(method, page="1"):
        socket_util.send_msg("x" * 21 + f"{method}\x01anonymous\x01{page}\x012000")

    def login():
        socket_util.SocketUtil().connect("0")
        send("login")
        return SimpleNamespace(error_code="0")

    sdk = SimpleNamespace(login=login)
    modules = {"baostock": sdk, "baostock.util.socketutil": socket_util,
               "baostock.common.context": context, "baostock.common.contants": constants}
    original_import = providers.importlib.import_module
    monkeypatch.setattr(providers.importlib, "import_module", lambda name: modules[name] if name in modules else original_import(name))
    fake_socket = SimpleNamespace(close=lambda: None)
    monkeypatch.setattr(providers.socket, "create_connection", lambda *args, **kwargs: fake_socket)
    monkeypatch.setattr(providers, "_read_baostock_wire", lambda *args: {"wire_base64": "", "decoded": "ok"})

    class Transport:
        timeout_seconds = 1
        calls = []
        def call(self, source, operation, params, fn):
            self.calls.append((source, operation, dict(params)))
            return fn(), f"raw-{len(self.calls)}"

    transport = Transport()
    provider = BaoStockProvider(transport)
    provider._execute("daily", {"symbol": "sh.600519"},
                      lambda bs: (send("query_history_k_data_plus", "1"),
                                  send("query_history_k_data_plus", "2")))
    assert provider.last_raw_ids == ["raw-1", "raw-2", "raw-3"]
    sdk.logout = lambda: (send("logout"), SimpleNamespace(error_code="0"))[1]
    provider.close()
    assert [call[1] for call in transport.calls] == [
        "login", "query_history_k_data_plus", "query_history_k_data_plus", "logout"]
    assert transport.calls[2][2]["page"] == "2"
    assert socket_util.send_msg is original_send
    assert socket_util.SocketUtil.connect is original_connect
    assert context.default_socket == "previous-sdk-socket"
