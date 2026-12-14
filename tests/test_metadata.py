import json
import re
import struct
import unittest
import zipfile
from datetime import date
from io import BytesIO

import openpyxl

from stock_ingest.metadata import (
    MetadataError,
    _fetch_bse,
    _fetch_sse,
    _fetch_szse,
    fetch_securities,
    industry_summary,
    parse_shenwan,
)


def workbook(rows, sheet="Sheet"):
    book = openpyxl.Workbook()
    book.active.title = sheet
    for row in rows:
        book.active.append(row)
    stream = BytesIO()
    book.save(stream)
    return stream.getvalue()


def dictionary():
    # Deliberately unrelated code prefixes prove that hierarchy uses explicit
    # parent rows rather than assuming code prefixes describe the parents.
    return workbook([
        ["新版一级行业", "新版二级行业", "新版三级行业", "行业代码"],
        ["食品饮料", None, None, "340000"],
        [None, "白酒Ⅱ", None, "340500"],
        [None, None, "白酒Ⅲ", "990001"],
        ["银行", None, None, "480000"],
        [None, "股份制银行Ⅱ", None, "480300"],
        [None, None, "股份制银行Ⅲ", "990002"],
    ], "新旧对比版本2")


def assignments(rows):
    return workbook([["股票代码", "计入日期", "行业代码", "更新日期"], *rows])


def legacy_assignments(rows):
    """Build a minimal BIFF4 sheet for the xlrd path, without Office metadata."""
    def record(kind, data):
        return struct.pack("<HH", kind, len(data)) + data

    sheet = bytearray(record(0x0409, struct.pack("<HHH", 0x0400, 0x0010, 0)))  # BOF
    sheet.extend(record(0x0042, struct.pack("<H", 936)))  # GBK code page
    for r, row in enumerate([["股票代码", "计入日期", "行业代码", "更新日期"], *rows]):
        for c, value in enumerate(row):
            label = value.encode("gbk")
            sheet.extend(record(0x0204, struct.pack("<HHHH", r, c, 0, len(label)) + label))
    sheet.extend(record(0x000A, b""))  # EOF
    return bytes(sheet)


def wrong_dimension(body):
    """Reproduce the live SZSE export's incorrect worksheet dimension."""
    output = BytesIO()
    with zipfile.ZipFile(BytesIO(body)) as source, zipfile.ZipFile(output, "w") as target:
        for name in source.namelist():
            content = source.read(name)
            if name == "xl/worksheets/sheet1.xml":
                content = re.sub(rb'<dimension ref="[^"]+"', b'<dimension ref="A1:A1"', content)
            target.writestr(name, content)
    return output.getvalue()


class FakeTransport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def get(self, url, params=None, headers=None):
        return self._request("GET", url, params, headers)

    def post(self, url, data=None, headers=None):
        return self._request("POST", url, data, headers)

    def _request(self, method, url, params, headers):
        self.requests.append((method, url, params, headers))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        if not isinstance(response, bytes):
            response = json.dumps(response).encode()
        return response, f"raw-{len(self.requests)}"


def sh_page(code="600519", *, total=1, page=1):
    return {"pageHelp": {"total": total, "pageNo": page}, "result": [
        {"A_STOCK_CODE": code, "SEC_NAME_CN": "测试股份", "LIST_DATE": "2001-07-31"}]}


def bj_page(code="920002", *, total=1, pages=1, page=0):
    return [{"totalPages": pages, "totalElements": total, "number": page, "content": [
        {"xxzqdm": code, "xxzqjc": "万达轴承", "bjssrq": "2024-05-30"}]}]


class ShenwanTests(unittest.TestCase):
    def parse(self, rows, symbols=None):
        return parse_shenwan(assignments(rows), dictionary(), symbols or ["sz.000001"],
                             date(2026, 10, 1), ["assignments-raw", "dictionary-raw"])

    def test_numeric_stock_code_preserved_and_explicit_parent_mapping(self):
        result = self.parse([[1, "2021-07-30", "990002", "2025-12-15"]])[0]
        self.assertEqual(result.symbol, "sz.000001")
        self.assertEqual(result.status, "mapped")
        self.assertEqual((result.l1_code, result.l1_name), ("480000", "银行"))
        self.assertEqual((result.l2_code, result.l2_name), ("480300", "股份制银行Ⅱ"))
        self.assertEqual((result.l3_code, result.l3_name), ("990002", "股份制银行Ⅲ"))
        self.assertEqual(result.raw_ids, ("assignments-raw", "dictionary-raw"))
        self.assertIn("not historical reconstruction", result.detail)

    def test_unknown_latest_assignment_does_not_fall_back_to_old_known_code(self):
        result = self.parse([[1, "2021-07-30", "990002", "2025-12-15"],
                             [1, "2026-06-01", "123456", "2026-06-01"]])[0]
        self.assertEqual(result.status, "unmapped")
        self.assertEqual(result.l3_code, "123456")
        self.assertIsNone(result.l1_code)
        self.assertIsNone(result.l3_name)

    def test_contradictory_leaf_names_are_rejected(self):
        body = workbook([["新版一级行业", "新版二级行业", "新版三级行业", "行业代码"],
                         ["一级", None, None, "100000"],
                         [None, "二级", None, "110000"],
                         [None, None, "三级甲", "111000"],
                         [None, None, "三级乙", "111000"]], "新旧对比版本2")
        with self.assertRaisesRegex(MetadataError, "contradictory"):
            parse_shenwan(assignments([]), body, ["sh.600519"], date(2026, 10, 1), [])

    def test_same_date_conflicting_assignment_is_ambiguous(self):
        result = self.parse([[1, "2021-07-30", "990002", "2025-12-15"],
                             [1, "2021-07-30", "990001", "2026-06-01"]])[0]
        self.assertEqual(result.status, "ambiguous")

    def test_future_assignment_does_not_replace_current_snapshot(self):
        result = self.parse([[1, "2021-07-30", "990002", "2025-12-15"],
                             [1, "2027-01-01", "990001", "2026-09-01"]])[0]
        self.assertEqual(result.l3_code, "990002")

    def test_exact_duplicate_assignment_is_not_a_conflict(self):
        row = [1, "2021-07-30", "990002", "2025-12-15"]
        self.assertEqual(self.parse([row, row])[0].status, "mapped")

    def test_bad_date_blocks_symbol_and_missing_symbol_is_explicit(self):
        result = self.parse([[1, "not-a-date", "990002", "2025-12-15"]], ["sz.000001", "bj.920002"])
        self.assertEqual([row.status for row in result], ["invalid", "unmapped"])
        self.assertEqual(industry_summary(result)["unresolved_symbols"], ["sz.000001", "bj.920002"])

    def test_assignment_without_exchange_does_not_guess_between_equal_codes(self):
        rows = self.parse([[1, "2021-07-30", "990002", "2025-12-15"]], ["sz.000001", "sh.000001"])
        self.assertEqual([row.status for row in rows], ["ambiguous", "ambiguous"])

    def test_parentless_dictionary_is_rejected(self):
        body = workbook([["新版一级行业", "新版二级行业", "新版三级行业", "行业代码"],
                         [None, None, "白酒Ⅲ", "990001"]], "新旧对比版本2")
        with self.assertRaisesRegex(MetadataError, "without parents"):
            parse_shenwan(assignments([]), body, ["sh.600519"], date(2026, 10, 1), [])

    def test_legacy_xls_assignments_with_xlsx_dictionary(self):
        body = legacy_assignments([
            ["600519", "2021-07-30", "990001", "2025-12-15"],
            ["000001", "2021-07-30", "990002", "2025-12-15"],
        ])
        result = parse_shenwan(body, dictionary(), ["sh.600519", "sz.000001"],
                               date(2026, 10, 1), ["assignments-raw", "dictionary-raw"])
        self.assertEqual([(r.l1_name, r.l2_name, r.status) for r in result],
                         [("食品饮料", "白酒Ⅱ", "mapped"), ("银行", "股份制银行Ⅱ", "mapped")])


class SecurityMasterTests(unittest.TestCase):
    def test_sse_fetches_all_reported_pages(self):
        transport = FakeTransport([sh_page(total=2), sh_page("600000", total=2, page=2)])
        result = _fetch_sse(transport, "1")
        self.assertEqual([r.symbol for r in result], ["sh.600519", "sh.600000"])
        self.assertEqual(result[0].listed_date, date(2001, 7, 31))
        self.assertEqual(transport.requests[1][2]["pageHelp.pageNo"], "2")

    def test_sse_duplicate_page_is_failure_not_shortened_success(self):
        transport = FakeTransport([sh_page(total=2), sh_page(total=2, page=2)])
        with self.assertRaisesRegex(MetadataError, "duplicate"):
            _fetch_sse(transport, "1")

    def test_sse_missing_total_is_not_assumed_complete(self):
        response = sh_page()
        del response["pageHelp"]["total"]
        with self.assertRaisesRegex(MetadataError, "total"):
            _fetch_sse(FakeTransport([response]), "1")

    def test_sse_total_change_is_failure(self):
        with self.assertRaisesRegex(MetadataError, "total changed"):
            _fetch_sse(FakeTransport([sh_page(total=2), sh_page("600000", total=3, page=2)]), "1")

    def test_szse_xlsx_count_must_match_official_report_total(self):
        body = workbook([["A股代码", "A股简称", "A股上市日期"], [1, "平安银行", "1991-04-03"]])
        with self.assertRaisesRegex(MetadataError, "expects 2"):
            _fetch_szse(FakeTransport([body, [{"metadata": {"tabkey": "tab1", "recordcount": 2}}]]))
        rows = _fetch_szse(FakeTransport([body, [{"metadata": {"tabkey": "tab1", "recordcount": 1}}]]))
        self.assertEqual(rows[0].symbol, "sz.000001")
        self.assertEqual(rows[0].raw_ids, ("raw-1", "raw-2"))

    def test_bse_parenthesized_json_named_fields_and_count(self):
        transport = FakeTransport([("(" + json.dumps(bj_page()) + ");").encode()])
        result = _fetch_bse(transport)
        self.assertEqual(result[0].symbol, "bj.920002")
        self.assertEqual(result[0].listed_date, date(2024, 5, 30))
        self.assertEqual(transport.requests[0][0], "POST")

    def test_bse_live_null_callback_and_fxssrq_listing_date(self):
        response = bj_page()
        item = response[0]["content"][0]
        item["fxssrq"] = "20240530"
        del item["bjssrq"]
        transport = FakeTransport([("null(" + json.dumps(response) + ");").encode()])
        result = _fetch_bse(transport)
        self.assertEqual(result[0].listed_date, date(2024, 5, 30))

    def test_waf_html_is_not_treated_as_jsonp(self):
        with self.assertRaisesRegex(MetadataError, "Expected JSON"):
            _fetch_bse(FakeTransport([b'<html><script>null([{}]);</script></html>']))

    def test_szse_wrong_declared_dimension_does_not_truncate_workbook(self):
        body = workbook([["A股代码", "A股简称", "A股上市日期"],
                         [1, "平安银行", "1991-04-03"], [2, "万科A", "1991-01-29"]])
        transport = FakeTransport([wrong_dimension(body), [{"metadata": {"tabkey": "tab1", "recordcount": 2}}]])
        result = _fetch_szse(transport)
        self.assertEqual([item.symbol for item in result], ["sz.000001", "sz.000002"])

    def test_szse_uses_a_share_recordcount_among_multiple_tabs(self):
        body = workbook([["A股代码", "A股简称", "A股上市日期"], [1, "平安银行", "1991-04-03"]])
        report = [{"metadata": {"tabkey": "tab2", "recordcount": 0}, "data": [], "error": None},
                  {"metadata": {"tabkey": "tab1", "recordcount": 1, "pageno": 1,
                                "pagesize": 20, "pagecount": 1}, "data": [], "error": None}]
        self.assertEqual(_fetch_szse(FakeTransport([body, report]))[0].symbol, "sz.000001")

    def test_szse_report_error_cannot_be_masked_by_matching_count(self):
        body = workbook([["A股代码", "A股简称", "A股上市日期"], [1, "平安银行", "1991-04-03"]])
        report = [{"metadata": {"tabkey": "tab1", "recordcount": 1}, "error": "service unavailable"}]
        with self.assertRaisesRegex(MetadataError, "report error"):
            _fetch_szse(FakeTransport([body, report]))

    def test_bse_incomplete_final_page_is_failure(self):
        with self.assertRaisesRegex(MetadataError, "expected 2"):
            _fetch_bse(FakeTransport([bj_page(total=2)]))

    def test_full_master_does_not_return_shanghai_only_on_exchange_failure(self):
        transport = FakeTransport([sh_page(), sh_page("688001"), OSError("SZSE unavailable")])
        with self.assertRaisesRegex(OSError, "unavailable"):
            fetch_securities(transport)


if __name__ == "__main__":
    unittest.main()
