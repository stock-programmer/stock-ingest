import json
from datetime import date
from decimal import Decimal
from unittest.mock import Mock

import pytest

from stock_ingest.board_provider import EastmoneyBoards, ThsBoards, BoardProviderError, stock_symbol


BOARD = {"source": "eastmoney", "board_type": "industry", "code": "BK0475", "name": "银行"}
DAY = date(2026, 9, 30)


class Wire:
    def __init__(self, responses):
        self.responses, self.requests = list(responses), []

    def get(self, url, params=None, headers=None):
        self.requests.append(params)
        return json.dumps(self.responses.pop(0)).encode(), f"raw-{len(self.requests)}"


def page(total, rows):
    return {"rc": 0, "data": {"total": total, "diff": rows}}


def test_catalog_paginates_counts_not_short_page_and_preserves_code():
    wire = Wire([page(2, [{"f12": "BK0475", "f14": "银行"}]),
                 page(2, [{"f12": "BK0420", "f14": "航空"}])])
    rows = EastmoneyBoards(wire).catalog("industry")
    assert [r["code"] for r in rows] == ["BK0475", "BK0420"]
    assert rows[0]["raw_ids"] == ["raw-1", "raw-2"]
    assert [request["pn"] for request in wire.requests] == [1, 2]
    assert wire.requests[0]["fs"] == "m:90 t:2 f:!50"


@pytest.mark.parametrize("second", [page(2, []), page(3, [{"f12": "000002", "f14": "万科"}]),
                                       page(2, [{"f12": "000001", "f14": "平安银行"}])])
def test_partial_changed_or_repeated_members_never_publish(second):
    wire = Wire([page(2, [{"f12": "000001", "f14": "平安银行"}]), second])
    with pytest.raises(BoardProviderError):
        EastmoneyBoards(wire).members(BOARD)


def test_members_keep_leading_zero_and_beijing_identity():
    wire = Wire([page(2, [{"f12": "000001", "f14": "平安银行"}, {"f12": "920002", "f14": "万达轴承"}])])
    rows, _ = EastmoneyBoards(wire).members(BOARD)
    assert [r["symbol"] for r in rows] == ["sz.000001", "bj.920002"]
    assert stock_symbol("600519.SH") == "sh.600519"
    with pytest.raises(BoardProviderError):
        stock_symbol("600519.SZ")


def history(line="2026-09-30,10,11,12,9,123,456"):
    return {"rc": 0, "data": {"code": "BK0475", "market": 90, "klines": [line]}}


def test_daily_index_ohlc_and_volume_units():
    wire = Wire([history()])
    row = EastmoneyBoards(wire).bars(BOARD, DAY, DAY)[0]
    assert row["close"] == Decimal(11)
    assert row["volume"] == Decimal(12300)
    assert row["amount"] == Decimal(456)
    assert wire.requests[0]["fqt"] == 0


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-1"])
def test_bad_prices_rejected(value):
    with pytest.raises(BoardProviderError):
        EastmoneyBoards(Wire([history(f"2026-09-30,10,{value},12,9,123,456")])).bars(BOARD, DAY, DAY)


def test_wrong_history_identity_rejected():
    payload = history()
    payload["data"]["code"] = "BK0420"
    with pytest.raises(BoardProviderError):
        EastmoneyBoards(Wire([payload])).bars(BOARD, DAY, DAY)


def test_eastmoney_empty_history_and_foreign_board_never_succeed():
    payload = history()
    payload["data"]["klines"] = []
    with pytest.raises(BoardProviderError, match="empty"):
        EastmoneyBoards(Wire([payload])).bars(BOARD, DAY, DAY)
    wire = Wire([])
    for board in [{**BOARD, "source": "shenwan"}, {**BOARD, "code": "801737"}]:
        with pytest.raises(BoardProviderError):
            EastmoneyBoards(wire).bars(board, DAY, DAY)
    assert wire.requests == []


def test_ths_no_token_or_web_id_invention(monkeypatch):
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    with pytest.raises(BoardProviderError, match="TUSHARE_TOKEN"):
        ThsBoards(None)


def test_ths_token_does_not_enter_archive_or_exception():
    transport = Mock()
    transport.timeout_seconds = 5
    transport.session.post.side_effect = RuntimeError("secret-example")
    captured = []
    def call(source, operation, params, fn):
        captured.append(params)
        return fn(), "raw-id"
    transport.call.side_effect = call
    with pytest.raises(BoardProviderError) as error:
        ThsBoards(transport, "secret-example").catalog("industry")
    assert "secret-example" not in str(error.value)
    assert "secret-example" not in json.dumps(captured)
    assert transport.session.post.call_args.kwargs["allow_redirects"] is False


def test_ths_current_member_field_names_and_snapshot():
    transport = Mock()
    transport.call.return_value = ({"fields": ["ts_code", "con_code", "con_name"],
        "items": [["885001.TI", "000001.SZ", "平安银行"]]}, "raw-ths")
    rows, raw = ThsBoards(transport, "test").members({"code": "885001.TI"})
    assert rows == [{"symbol": "sz.000001", "name": "平安银行"}]
    assert raw == ["raw-ths"]


def test_ths_row_limit_fail_closed():
    transport = Mock()
    transport.call.return_value = ({"fields": ["ts_code", "name"],
        "items": [["885001.TI", "测试"]]*5000}, "raw-ths")
    with pytest.raises(BoardProviderError, match="truncation"):
        ThsBoards(transport, "test").catalog("industry")
