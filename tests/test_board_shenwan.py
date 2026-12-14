import json
import unittest
from datetime import date, timedelta
from decimal import Decimal

from stock_ingest.board_provider import BoardProviderError
from stock_ingest.board_shenwan import ShenwanBoards


BOARD = {"source": "shenwan", "board_type": "industry_l1", "code": "801780", "name": "银行"}


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests = []

    def get(self, url, params=None):
        self.requests.append((url, params))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        body = response if isinstance(response, bytes) else json.dumps(response, ensure_ascii=False).encode("utf-8")
        return body, f"raw-{len(self.requests)}"


def payload(data):
    return {"code": "200", "data": data}


def page(rows, count=None, next_page=None):
    return payload({"count": len(rows) if count is None else count,
                    "results": rows, "next": next_page, "previous": None})


def history(day="2026-09-30", **updates):
    return {"swindexcode": "801780", "bargaindate": day, "openindex": "4144.67",
            "maxindex": "4212.11", "minindex": "4144.67", "closeindex": "4203.77",
            "bargainamount": "33.68114115", "bargainsum": "265.14429914", **updates}


class ShenwanBoardTests(unittest.TestCase):
    def test_l3_catalog_uses_latest_published_day_and_all_analysis_pages(self):
        latest = date.today() - timedelta(days=2)
        older = latest - timedelta(days=1)
        def row(code, day, name):
            return {"swindexcode": code, "swindexname": name,
                    "bargaindate": f"{day}T08:00:00+08:00", "closeindex": "1000"}
        wire = FakeTransport(page([row("801010", older, "农林牧渔"), row("801010", latest, "农林牧渔")]),
            page([row("857371", latest, "锂电池")], 2, "?page=2"),
            page([row("857375", latest, "蓄电池及其他电池")], 2))
        rows = ShenwanBoards(wire).catalog("industry_l3")
        self.assertEqual([r["code"] for r in rows], ["857371", "857375"])
        self.assertEqual(rows[0]["raw_ids"], ["raw-1", "raw-2", "raw-3"])
        self.assertEqual(wire.requests[1][1]["start_date"], latest.isoformat())
        self.assertEqual(wire.requests[1][1]["index_type"], "三级行业")
        self.assertTrue(all("index_analysis_report" in url for url, _ in wire.requests))

    def test_analysis_pages_preserve_missing_sessions_and_timestamp_dates(self):
        first = {"swindexcode": "857375", "bargaindate": "2026-09-24T08:00:00+08:00", "closeindex": "1566.67"}
        last = {"swindexcode": "857375", "bargaindate": "2026-10-09T08:00:00+08:00", "closeindex": "1591.41"}
        wire = FakeTransport(page([last], 2, "?page=2"), page([first], 2))
        rows = ShenwanBoards(wire).close_observations(
            {"source": "shenwan", "board_type": "industry_l3", "code": "857375"}, date(2026, 9, 24), date(2026, 10, 9))
        self.assertEqual([r["trade_date"] for r in rows], [date(2026, 9, 24), date(2026, 10, 9)])
        self.assertEqual(rows[0]["close"], Decimal("1566.67"))
        self.assertEqual(rows[1]["raw_ids"], ["raw-1", "raw-2"])

    def test_analysis_rejects_wrong_identity_date_duplicate_or_nonpositive_close(self):
        valid = {"swindexcode": "801780", "bargaindate": "2026-09-30T08:00:00+08:00", "closeindex": "4000"}
        for data in [[{**valid, "swindexcode": "801010"}],
                     [{**valid, "bargaindate": "2026-09-29T08:00:00+08:00"}],
                     [{**valid, "bargaindate": "2026-09-30T08:00:00Z"}],
                     [{**valid, "closeindex": "0"}], [valid, valid]]:
            with self.subTest(data=data), self.assertRaises(BoardProviderError):
                ShenwanBoards(FakeTransport(page(data))).close_observations(BOARD, date(2026, 9, 30), date(2026, 9, 30))

    def test_full_trend_is_cached_for_consecutive_year_windows(self):
        wire = FakeTransport(payload([history("2025-09-30"), history("2026-09-30")]))
        adapter = ShenwanBoards(wire)
        one = adapter.bars(BOARD, date(2025, 1, 1), date(2025, 12, 31))
        two = adapter.bars(BOARD, date(2026, 1, 1), date(2026, 10, 9))
        self.assertEqual(len(wire.requests), 1)
        self.assertEqual(one[0]["raw_ids"], two[0]["raw_ids"])

    def test_catalog_decodes_chinese_and_preserves_every_page_raw_id(self):
        transport = FakeTransport(
            page([{"swindexcode": "801010", "swindexname": "农林牧渔"}], 2, "?page=2"),
            page([{"swindexcode": "801780", "swindexname": "银行"}], 2))
        rows = ShenwanBoards(transport).catalog("industry_l1")
        self.assertEqual([row["name"] for row in rows], ["农林牧渔", "银行"])
        self.assertEqual(rows[0]["raw_ids"], ["raw-1", "raw-2"])
        self.assertEqual(transport.requests[1][1]["page"], 2)
        self.assertEqual(transport.requests[0][1]["indextype"], "一级行业")

    def test_level_two_catalog(self):
        transport = FakeTransport(page([{"swindexcode": "801016", "swindexname": "种植业"}]))
        self.assertEqual(ShenwanBoards(transport).catalog("industry_l2")[0]["board_type"], "industry_l2")
        self.assertEqual(transport.requests[0][1]["indextype"], "二级行业")

    def test_members_pagination_and_market_normalization(self):
        transport = FakeTransport(
            page([{"stockcode": "002142", "stockname": "宁波银行"}], 2, "?page=2"),
            page([{"stockcode": "600036", "stockname": "招商银行"}], 2))
        members, raw_ids = ShenwanBoards(transport).members(BOARD)
        self.assertEqual([row["symbol"] for row in members], ["sz.002142", "sh.600036"])
        self.assertEqual(raw_ids, ["raw-1", "raw-2"])

    def test_failed_member_snapshots_never_return_partial_results(self):
        row = {"stockcode": "002142", "stockname": "宁波银行"}
        cases = [
            [page([row], 2)],
            [page([row], 2, "?page=2"), page([], 2)],
            [page([row], 2, "?page=2"), page([row], 2)],
            [page([row], 2, "?page=2"), page([{"stockcode": "600036", "stockname": "招商银行"}], 3)],
            [page([row], 1, "?page=2")],
            [page([], 0)],
            [page([row], True)],
            [payload({"count": 1, "results": [row]})],
        ]
        for responses in cases:
            with self.subTest(responses=responses), self.assertRaises(BoardProviderError):
                ShenwanBoards(FakeTransport(*responses)).members(BOARD)

    def test_rejects_json_error_empty_wrong_schema_and_html(self):
        cases = [b"<html>busy</html>", payload(None), {"code": "508", "data": []},
                 payload({"results": []}), payload([])]
        for response in cases:
            with self.subTest(response=response), self.assertRaises(BoardProviderError):
                ShenwanBoards(FakeTransport(response)).bars(BOARD, date(2026, 9, 1), date(2026, 9, 30))

    def test_history_validates_full_payload_then_filters_and_sorts(self):
        transport = FakeTransport(payload([history(), history("2025-09-30"), history("2026-09-29")]))
        rows = ShenwanBoards(transport).bars(BOARD, date(2026, 9, 1), date(2026, 9, 30))
        self.assertEqual([row["trade_date"] for row in rows], [date(2026, 9, 29), date(2026, 9, 30)])
        self.assertEqual(rows[-1]["close"], Decimal("4203.77"))
        self.assertEqual(rows[-1]["raw_ids"], ["raw-1"])
        self.assertEqual(transport.requests[0][1], {"swindexcode": "801780", "period": "DAY"})
        # Until this endpoint's own units are verified, unknown volume/amount
        # must not silently reuse Tushare's incompatible scale.
        self.assertIsNone(rows[-1]["volume"])
        self.assertIsNone(rows[-1]["amount"])

    def test_outside_window_values_do_not_block_valid_requested_history(self):
        transport = FakeTransport(payload([
            history(), history("2018-11-06", openindex="1547.75", maxindex="1570.11",
                               minindex="1527.63", closeindex="1993.96"),
            history("2017-09-30", openindex=None, bargainamount="NaN", bargainsum="bad"),
        ]))
        rows = ShenwanBoards(transport).bars(BOARD, date(2026, 9, 1), date(2026, 9, 30))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["close"], Decimal("4203.77"))

    def test_bad_history_inside_requested_window_fails(self):
        for updates in [dict(maxindex="4000"), dict(bargainamount="NaN"),
                        dict(bargainsum="bad"), dict(openindex=None)]:
            with self.subTest(updates=updates), self.assertRaises(BoardProviderError):
                ShenwanBoards(FakeTransport(payload([history(**updates)]))).bars(
                    BOARD, date(2026, 9, 1), date(2026, 9, 30))

    def test_outside_window_identity_date_and_duplicates_still_fail(self):
        cases = [
            [history(), history("2025-09-30"), history("2025-09-30")],
            [history(), history("2025-09-30", swindexcode="801010")],
            [history(), history("not-a-date")],
        ]
        for data in cases:
            with self.subTest(data=data), self.assertRaises(BoardProviderError):
                ShenwanBoards(FakeTransport(payload(data))).bars(BOARD, date(2026, 9, 1), date(2026, 9, 30))

    def test_no_rows_in_window_is_not_a_successful_sync(self):
        with self.assertRaises(BoardProviderError):
            ShenwanBoards(FakeTransport(payload([history("2025-09-30")]))).bars(
                BOARD, date(2026, 9, 1), date(2026, 9, 30))

    def test_rejects_cross_provider_board_and_oversized_range_before_network(self):
        transport = FakeTransport()
        adapter = ShenwanBoards(transport)
        for board in [{**BOARD, "source": "ths"}, {**BOARD, "code": "801780.SI"},
                      {**BOARD, "board_type": "industry_l3"}]:
            with self.subTest(board=board), self.assertRaises(BoardProviderError):
                adapter.members(board)
        for start, end in [(date(2024, 1, 1), date(2026, 1, 1)),
                           (date(2026, 9, 30), date(2026, 9, 1))]:
            with self.assertRaises(BoardProviderError):
                adapter.bars(BOARD, start, end)
        self.assertEqual(transport.requests, [])


if __name__ == "__main__":
    unittest.main()
