import json
import unittest
from datetime import date
from decimal import Decimal

from stock_ingest.board_provider import BoardProviderError
from stock_ingest.board_tencent import TencentShenwanChannel


BOARD = {"source": "shenwan", "board_type": "industry_l2", "code": "801737", "name": "电池"}
NATIVE = "pt01801737"
START, END = date(2026, 9, 28), date(2026, 10, 9)


def payload(data, **updates):
    return {"code": 0, "msg": "ok", "data": data, **updates}


def catalog(code=NATIVE, name="电池"):
    return {"bd_code": code, "bd_name": name}


def bar(day="2026-10-09", close="19990.30"):
    return [day, "19579.89", close, "20000.00", "19000.00", "123.00", {}, "1.0", "100.00", "0", "0"]


def history(rows=None):
    quote = [""] * 31
    quote[1], quote[2], quote[30] = "电池", "01801737", "20261009150006"
    return payload({NATIVE: {"day": rows or [bar()], "qt": {NATIVE: quote}}}, msg="")


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests = []

    def get(self, url, params=None, headers=None):
        self.requests.append((url, params, headers))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        body = response if isinstance(response, bytes) else json.dumps(response, ensure_ascii=False).encode("utf-8")
        return body, f"raw-{len(self.requests)}"


def adapter_for(response):
    transport = FakeTransport(payload([catalog()]), payload([]), response)
    return TencentShenwanChannel(transport), transport


class TencentShenwanTests(unittest.TestCase):
    def test_native_catalogue_terminal_page_is_confirmed_and_cached_for_history(self):
        adapter, transport = adapter_for(history())
        boards = adapter.catalog("industry_l2")
        self.assertEqual(boards[0]["code"], "801737")
        self.assertEqual(boards[0]["native_code"], NATIVE)
        self.assertEqual(boards[0]["source_family"], "tencent")
        self.assertEqual(boards[0]["raw_ids"], ["raw-1", "raw-2"])
        rows = adapter.bars(BOARD, START, END)
        self.assertEqual(rows[0]["close"], Decimal("19990.30"))
        self.assertEqual(rows[0]["raw_ids"], ["raw-1", "raw-2", "raw-3"])
        self.assertIsNone(rows[0]["volume"])
        self.assertIsNone(rows[0]["amount"])
        self.assertEqual(transport.requests[1][1]["p"], 2)
        self.assertEqual(len(transport.requests), 3)

    def test_server_short_page_does_not_silently_end_catalogue(self):
        transport = FakeTransport(payload([catalog()]), payload([catalog("pt01801766", "影视院线")]), payload([]))
        rows = TencentShenwanChannel(transport).catalog("industry_l2")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[-1]["raw_ids"], ["raw-1", "raw-2", "raw-3"])

    def test_gbk_names_are_decoded_without_replacement(self):
        data = json.dumps(history(), ensure_ascii=False).encode("gbk")
        adapter, _ = adapter_for(data)
        self.assertEqual(adapter.bars(BOARD, START, END)[0]["close"], Decimal("19990.30"))

    def test_catalogue_failures_do_not_publish_partial_mapping(self):
        cases = [
            [payload([])],
            [payload([catalog()]), payload([catalog()])],
            [payload([catalog()]), RuntimeError("offline")],
            [payload([catalog("pt02801737")])],
            [payload([catalog(name="\ufffd")])],
            [payload({"items": []})],
            [payload([catalog()], code=True)],
            [payload([catalog()], msg="param error")],
            [b"<html>busy</html>"],
        ]
        for responses in cases:
            with self.subTest(responses=responses):
                adapter = TencentShenwanChannel(FakeTransport(*responses))
                with self.assertRaises((BoardProviderError, RuntimeError)):
                    adapter.catalog("industry_l2")
                self.assertEqual(adapter._catalogs, {})

    def test_catalogue_pagination_and_row_limits(self):
        adapter = TencentShenwanChannel(FakeTransport(payload([catalog()]), payload([catalog("pt01801766", "影视院线")])))
        adapter.MAX_PAGES = 2
        with self.assertRaisesRegex(BoardProviderError, "pagination limit"):
            adapter.catalog("industry_l2")
        adapter = TencentShenwanChannel(FakeTransport(payload([catalog(), catalog("pt01801766", "影视院线")])))
        adapter.PAGE_SIZE = 1
        with self.assertRaisesRegex(BoardProviderError, "oversized"):
            adapter.catalog("industry_l2")

    def test_cross_publisher_and_unestablished_levels_fail_before_history(self):
        for updates in [{"source": "ths"}, {"board_type": "industry_l3"},
                        {"board_type": "industry_l1"}, {"code": "801737.SI"}]:
            with self.subTest(updates=updates):
                transport = FakeTransport()
                with self.assertRaises(BoardProviderError):
                    TencentShenwanChannel(transport).bars({**BOARD, **updates}, START, END)
                self.assertEqual(transport.requests, [])

    def test_code_cannot_be_constructed_without_catalogue_evidence(self):
        adapter = TencentShenwanChannel(FakeTransport(payload([catalog("pt01801766", "影视院线")]), payload([])))
        with self.assertRaisesRegex(BoardProviderError, "absent"):
            adapter.bars(BOARD, START, END)
        adapter = TencentShenwanChannel(FakeTransport(payload([catalog()]), payload([])))
        with self.assertRaisesRegex(BoardProviderError, "name mismatch"):
            adapter.bars({**BOARD, "name": "其他电池"}, START, END)

    def test_range_filter_and_sort_preserve_all_payload_date_integrity(self):
        data = history([bar(), bar("2026-09-24"), bar("2026-09-28", "19217.96")])
        adapter, _ = adapter_for(data)
        rows = adapter.bars(BOARD, START, END)
        self.assertEqual([r["trade_date"] for r in rows], [START, END])
        self.assertEqual(rows[0]["close"], Decimal("19217.96"))
        data["data"][NATIVE]["day"].append(bar("2026-09-24"))
        with self.assertRaisesRegex(BoardProviderError, "Duplicate"):
            adapter_for(data)[0].bars(BOARD, START, END)

    def test_wrong_quote_identity_name_and_timestamp_are_rejected(self):
        for position, value in [(2, "01801766"), (1, "影视院线"), (30, "202610091500"),
                                (30, "20261309150006"), (30, "20260928150006")]:
            with self.subTest(position=position, value=value):
                data = history()
                data["data"][NATIVE]["qt"][NATIVE][position] = value
                with self.assertRaises(BoardProviderError):
                    adapter_for(data)[0].bars(BOARD, START, END)
        data = history()
        data["data"]["pt01801766"] = data["data"].pop(NATIVE)
        with self.assertRaises(BoardProviderError):
            adapter_for(data)[0].bars(BOARD, START, END)

    def test_daily_failure_empty_bad_prices_bad_dates_or_adjusted_array(self):
        cases = [history(), history(), history(), history(), history()]
        cases[0]["data"][NATIVE]["day"] = []
        cases[1]["data"][NATIVE]["day"][0][2] = "NaN"
        cases[2]["data"][NATIVE]["day"][0][0] = "2026-02-30"
        cases[3]["data"][NATIVE]["day"][0][3] = "1"
        cases[4]["data"][NATIVE]["qfqday"] = cases[4]["data"][NATIVE].pop("day")
        for data in cases:
            with self.subTest(data=data), self.assertRaises(BoardProviderError):
                adapter_for(data)[0].bars(BOARD, START, END)

    def test_row_limit_is_not_a_complete_window(self):
        adapter, _ = adapter_for(history())
        adapter.MAX_ROWS = 1
        with self.assertRaisesRegex(BoardProviderError, "possible truncation"):
            adapter.bars(BOARD, START, END)
        adapter, _ = adapter_for(history())
        adapter.MAX_ROWS = 1
        self.assertEqual(len(adapter.bars(BOARD, END, END)), 1)

    def test_invalid_request_and_empty_requested_window(self):
        for start, end in [(END, START), (date(2024, 1, 1), END)]:
            transport = FakeTransport()
            with self.assertRaises(BoardProviderError):
                TencentShenwanChannel(transport).bars(BOARD, start, end)
            self.assertFalse(transport.requests)
        with self.assertRaisesRegex(BoardProviderError, "No Tencent"):
            adapter_for(history([bar("2026-09-24")]))[0].bars(BOARD, START, END)


if __name__ == "__main__":
    unittest.main()
