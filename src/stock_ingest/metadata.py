"""Official current security lists and the SW2021 industry snapshot.

These adapters fail closed on incomplete downloads. They do not infer a current
universe from a price feed, nor claim that today's industry snapshot reconstructs
historical classifications. All requests use the caller's shared transport.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from io import BytesIO
from typing import Any, Protocol

from .models import Industry, Security

SSE_URL = "https://query.sse.com.cn/sseQuery/commonQuery.do"
SZSE_URL = "https://www.szse.cn/api/report/ShowReport"
BSE_URL = "https://www.bse.cn/nqxxController/nqxxCnzq.do"
SW_ASSIGNMENTS_URL = "https://www.swsresearch.com/swindex/pdf/SwClass2021/StockClassifyUse_stock.xls"
SW_DICTIONARY_URL = "https://www.swsresearch.com/swindex/pdf/SwClass2021/2014to2021.xlsx"


class Transport(Protocol):
    def get(self, url: str, params: dict | None = None, headers: dict | None = None) -> tuple[bytes, str]: ...
    def post(self, url: str, data: dict | None = None, headers: dict | None = None) -> tuple[bytes, str]: ...


class MetadataError(ValueError):
    """A schema, identity or completeness error; partial lists are never returned."""


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _code(value: Any) -> str:
    text = _text(value)
    try:
        number = Decimal(text)
        if not number.is_finite() or number != number.to_integral_value() or not 0 <= number < 1000000:
            raise ValueError
    except (InvalidOperation, ValueError):
        raise MetadataError(f"Invalid six-digit code: {text!r}") from None
    return f"{int(number):06d}"


def _date(value: Any, *, optional: bool = False) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = _text(value)
    if not text or text in ("-", "--"):
        if optional:
            return None
        raise MetadataError("Missing date")
    try:
        if re.fullmatch(r"\d{8}", text):
            return datetime.strptime(text, "%Y%m%d").date()
        return date.fromisoformat(text[:10].replace("/", "-"))
    except ValueError:
        raise MetadataError(f"Invalid date: {text!r}") from None


def _positive_count(value: Any, context: str) -> int:
    try:
        count = int(value)
        if str(count) != str(value) or count <= 0:
            raise ValueError
        return count
    except (TypeError, ValueError):
        raise MetadataError(f"Missing or invalid {context}: {value!r}") from None


def _json(body: bytes) -> Any:
    text = body.decode("utf-8-sig").strip()
    # BSE's default JSONP callback is literally "null". Accept this observed
    # envelope only, never execute JavaScript or extract JSON from arbitrary HTML.
    if text.startswith("null("):
        text = text[4:]
    if text.startswith("(") and text.rstrip(";").endswith(")"):
        text = text.rstrip(";")[1:-1]
    try:
        return json.loads(text)
    except ValueError:
        raise MetadataError("Expected JSON/parenthesized JSON; response schema changed") from None


def _security(exchange: str, code: Any, name: Any, listed: Any, source: str, raw_id: str) -> Security:
    code = _code(code)
    patterns = {"sh": r"6\d{5}", "sz": r"(?:00|30)\d{4}", "bj": r"(?:[48]\d{5}|92\d{4})"}
    if not re.fullmatch(patterns[exchange], code):
        raise MetadataError(f"Unexpected A-share identity: {exchange}.{code}")
    name = _text(name)
    if not name or name in ("-", "--") or "<" in name:
        raise MetadataError(f"Missing or invalid name: {exchange}.{code}")
    return Security(f"{exchange}.{code}", name, listed_date=_date(listed, optional=True),
                    source=source, raw_ids=(raw_id,))


def _unique(rows: list[Security], context: str) -> None:
    codes = [row.symbol for row in rows]
    duplicate = [symbol for symbol, count in Counter(codes).items() if count > 1]
    if duplicate:
        raise MetadataError(f"{context}: duplicate securities/pages: {duplicate[:10]}")


def _fetch_sse(transport: Transport, board: str) -> list[Security]:
    rows: list[Security] = []
    total: int | None = None
    page = 1
    while total is None or len(rows) < total:
        params = {"STOCK_TYPE": board, "REG_PROVINCE": "", "CSRC_CODE": "", "STOCK_CODE": "",
                  "sqlId": "COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L", "COMPANY_STATUS": "2,4,5,7,8",
                  "type": "inParams", "isPagination": "true", "pageHelp.cacheSize": "1",
                  "pageHelp.beginPage": str(page), "pageHelp.pageSize": "500",
                  "pageHelp.pageNo": str(page), "pageHelp.endPage": str(page)}
        body, raw_id = transport.get(SSE_URL, params=params,
                                    headers={"Referer": "https://www.sse.com.cn/assortment/stock/list/share/"})
        data = _json(body)
        if not isinstance(data, dict) or not isinstance(data.get("result"), list):
            raise MetadataError(f"SSE board {board}: missing result rows; raw={raw_id}")
        help_ = data.get("pageHelp") or {}
        reported = _positive_count(help_.get("total"), "SSE total")
        if total is not None and reported != total:
            raise MetadataError(f"SSE board {board}: total changed during pagination")
        total = reported
        if help_.get("pageNo") is not None and int(help_["pageNo"]) != page:
            raise MetadataError(f"SSE board {board}: wrong page returned")
        if not data["result"]:
            raise MetadataError(f"SSE board {board}: empty page before reported total")
        for item in data["result"]:
            rows.append(_security("sh", item.get("A_STOCK_CODE"), item.get("SEC_NAME_CN"),
                                  item.get("LIST_DATE"), "sse", raw_id))
        _unique(rows, f"SSE board {board}")
        if len(rows) > total:
            raise MetadataError(f"SSE board {board}: rows exceed reported total")
        page += 1
    return rows


def _xlsx_rows(body: bytes, sheet: str | None = None) -> list[tuple]:
    import openpyxl

    try:
        book = openpyxl.load_workbook(BytesIO(body), read_only=True, data_only=True)
        try:
            ws = book[sheet] if sheet else book.worksheets[0]
            # The official SZSE export declares A1:A1 even when its sheet XML
            # contains thousands of rows. Scan actual cells rather than trusting
            # that dimension; pad rows so empty trailing cells keep their columns.
            ws.reset_dimensions()
            rows = list(ws.iter_rows(values_only=True))
            width = max((len(row) for row in rows), default=0)
            return [tuple(row) + (None,) * (width - len(row)) for row in rows]
        finally:
            book.close()
    except Exception as exc:
        raise MetadataError(f"Invalid workbook or missing worksheet: {type(exc).__name__}: {exc}") from exc


def _header(rows: list[tuple], fields: tuple[str, ...]) -> tuple[int, dict[str, int]]:
    for index, row in enumerate(rows[:20]):
        columns = {_text(value): i for i, value in enumerate(row) if _text(value)}
        if all(field in columns for field in fields):
            return index, columns
    raise MetadataError(f"Missing workbook columns: {fields}")


def _fetch_szse(transport: Transport) -> list[Security]:
    headers = {"Referer": "https://www.szse.cn/market/product/stock/list/index.html"}
    params = {"SHOWTYPE": "xlsx", "CATALOGID": "1110", "TABKEY": "tab1"}
    body, raw_id = transport.get(SZSE_URL, params=params, headers=headers)
    sheet = _xlsx_rows(body)
    index, columns = _header(sheet, ("A股代码", "A股简称", "A股上市日期"))
    rows = []
    for item in sheet[index + 1:]:
        if not any(_text(value) for value in item):
            continue
        rows.append(_security("sz", item[columns["A股代码"]], item[columns["A股简称"]],
                              item[columns["A股上市日期"]], "szse", raw_id))
    _unique(rows, "SZSE")
    # The workbook has no reliable count footer: compare its length against the
    # report service's own metadata rather than assuming any large list is full.
    body, count_raw = transport.get(SZSE_URL + "/data", params={
        "SHOWTYPE": "JSON", "CATALOGID": "1110", "TABKEY": "tab1", "PAGENO": "1"}, headers=headers)
    data = _json(body)
    reports = [item for item in data if isinstance(item, dict) and item.get("metadata", {}).get("tabkey") == "tab1"] if isinstance(data, list) else []
    # Some versions omit tabkey when a single TABKEY is requested.
    if not reports and isinstance(data, list) and len(data) == 1 and isinstance(data[0], dict):
        reports = data
    if len(reports) != 1:
        raise MetadataError("SZSE: cannot identify A-share report metadata")
    if reports[0].get("error") is not None:
        raise MetadataError(f"SZSE report error: {reports[0]['error']}")
    total = _positive_count(reports[0].get("metadata", {}).get("recordcount"), "SZSE recordcount")
    if len(rows) != total:
        raise MetadataError(f"SZSE: workbook contains {len(rows)} rows; report expects {total}")
    return [replace(row, raw_ids=(*row.raw_ids, count_raw)) for row in rows]


def _fetch_bse(transport: Transport) -> list[Security]:
    rows: list[Security] = []
    page, total, pages = 0, None, None
    while pages is None or page < pages:
        body, raw_id = transport.post(BSE_URL, data={"page": str(page), "typejb": "T", "xxfcbj[]": "2",
            "xxzqdm": "", "sortfield": "xxzqdm", "sorttype": "asc"}, headers={
            "Referer": "https://www.bse.cn/nq/listedcompany.html", "Origin": "https://www.bse.cn"})
        data = _json(body)
        if not isinstance(data, list) or len(data) != 1 or not isinstance(data[0], dict):
            raise MetadataError(f"BSE: unexpected response envelope; raw={raw_id}")
        data = data[0]
        page_total = _positive_count(data.get("totalElements"), "BSE totalElements")
        page_count = _positive_count(data.get("totalPages"), "BSE totalPages")
        if total is not None and (page_total != total or page_count != pages):
            raise MetadataError("BSE: totals changed during pagination")
        total, pages = page_total, page_count
        if data.get("number") is not None and int(data["number"]) != page:
            raise MetadataError("BSE: wrong page returned")
        items = data.get("content")
        if not isinstance(items, list) or not items:
            raise MetadataError("BSE: missing page content")
        for item in items:
            # Named fields only: dictionary insertion order is not a schema.
            listed = item.get("fxssrq", item.get("bjssrq", item.get("xxssrq")))
            rows.append(_security("bj", item.get("xxzqdm"), item.get("xxzqjc"), listed, "bse", raw_id))
        _unique(rows, "BSE")
        if len(rows) > total:
            raise MetadataError("BSE: rows exceed reported total")
        page += 1
    if len(rows) != total:
        raise MetadataError(f"BSE: received {len(rows)} rows; expected {total}")
    return rows


def fetch_securities(transport: Transport) -> list[Security]:
    """Return current official SH/SZ/BJ A-share lists, or raise on any failure.

    This is a current-universe snapshot, not a historical/delisted universe.
    Failures must not deactivate existing securities in the database.
    """
    rows = _fetch_sse(transport, "1") + _fetch_sse(transport, "8")
    rows += _fetch_szse(transport)
    rows += _fetch_bse(transport)
    _unique(rows, "Combined official master")
    if {row.symbol[:2] for row in rows} != {"sh", "sz", "bj"}:
        raise MetadataError("Missing exchange in current security universe")
    return sorted(rows, key=lambda row: row.symbol)


def _assignment_rows(body: bytes) -> list[tuple]:
    if body.startswith(b"PK"):
        return _xlsx_rows(body)
    import xlrd

    try:
        book = xlrd.open_workbook(file_contents=body)
        sheet = book.sheet_by_index(0)
        return [tuple(xlrd.xldate_as_datetime(cell.value, book.datemode) if cell.ctype == xlrd.XL_CELL_DATE
                      else cell.value for cell in sheet.row(index)) for index in range(sheet.nrows)]
    except Exception as exc:
        raise MetadataError(f"Invalid industry assignment workbook: {exc}") from exc


def _industry_dictionary(body: bytes) -> dict[str, tuple[str, str, str, str, str]]:
    rows = _xlsx_rows(body, "新旧对比版本2")
    index, columns = _header(rows, ("新版一级行业", "新版二级行业", "新版三级行业", "行业代码"))
    parent1: tuple[str, str] | None = None
    parent2: tuple[str, str] | None = None
    result: dict[str, tuple[str, str, str, str, str]] = {}
    for row in rows[index + 1:]:
        l1, l2, l3 = (_text(row[columns[key]]) for key in ("新版一级行业", "新版二级行业", "新版三级行业"))
        value = row[columns["行业代码"]]
        if not _text(value):
            continue
        code = _code(value)
        # Parent codes come from explicit parent rows. Do not derive hierarchy
        # by slicing codes or fill a new parent from an unrelated old column.
        if l1:
            parent1, parent2 = (code, l1), None
        elif l2:
            if parent1 is None:
                raise MetadataError(f"SW2021 level 2 without parent: {code}")
            parent2 = (code, l2)
        elif l3:
            if parent1 is None or parent2 is None:
                raise MetadataError(f"SW2021 level 3 without parents: {code}")
            parents = (*parent1, *parent2, l3)
            if code in result and result[code] != parents:
                raise MetadataError(f"SW2021 contradictory dictionary code: {code}")
            result[code] = parents
        else:
            raise MetadataError(f"SW2021 code without industry name: {code}")
    if not result:
        raise MetadataError("SW2021 dictionary is empty")
    return result


def parse_shenwan(assignments_bytes: bytes, dictionary_bytes: bytes, symbols: list[str],
                  as_of: date, raw_ids: list[str]) -> list[Industry]:
    """Resolve latest eligible assignments into the explicit SW2021 hierarchy.

    as_of labels the fetched snapshot; it is not a historical truth guarantee.
    Unknown latest codes never fall back to an earlier known classification.
    """
    if len(set(symbols)) != len(symbols):
        raise MetadataError("Duplicate requested industry symbols")
    requested: dict[str, list[str]] = defaultdict(list)
    for symbol in symbols:
        if not re.fullmatch(r"(?:sh|sz|bj)\.\d{6}", symbol):
            raise MetadataError(f"Invalid exchange-qualified symbol: {symbol}")
        requested[symbol[3:]].append(symbol)
    dictionary = _industry_dictionary(dictionary_bytes)
    rows = _assignment_rows(assignments_bytes)
    index, columns = _header(rows, ("股票代码", "计入日期", "行业代码", "更新日期"))
    candidates: dict[str, list[tuple[date, str]]] = defaultdict(list)
    invalid: dict[str, list[str]] = defaultdict(list)
    for number, row in enumerate(rows[index + 1:], start=index + 2):
        if not any(_text(value) for value in row):
            continue
        code = _code(row[columns["股票代码"]])
        if code not in requested:
            continue
        try:
            effective = _date(row[columns["计入日期"]])
            industry = _code(row[columns["行业代码"]])
            # Preserve update metadata in the archived workbook, but do not use
            # it to pretend today's corrected file was known historically.
            _date(row[columns["更新日期"]])
            if effective <= as_of:
                candidates[code].append((effective, industry))
        except MetadataError as exc:
            invalid[code].append(f"row {number}: {exc}")
    output = []
    for symbol in symbols:
        code = symbol[3:]
        args: dict[str, Any] = {"symbol": symbol, "as_of": as_of, "raw_ids": tuple(raw_ids)}
        if len(requested[code]) > 1:
            output.append(Industry(**args, status="ambiguous", detail="Assignment file omits exchange; duplicate code across requested exchanges"))
        elif invalid[code]:
            output.append(Industry(**args, status="invalid", detail="; ".join(invalid[code])))
        elif not candidates[code]:
            output.append(Industry(**args, detail="No assignment on or before snapshot date"))
        else:
            latest = max(day for day, _ in candidates[code])
            choices = {industry for day, industry in candidates[code] if day == latest}
            if len(choices) != 1:
                output.append(Industry(**args, status="ambiguous", detail=f"Conflicting latest assignments {latest}: {sorted(choices)}"))
                continue
            leaf = next(iter(choices))
            if leaf not in dictionary:
                output.append(Industry(**args, l3_code=leaf, detail=f"Latest assignment {latest}, code {leaf} absent from SW2021 dictionary"))
                continue
            p1, n1, p2, n2, n3 = dictionary[leaf]
            output.append(Industry(**args, l1_code=p1, l1_name=n1, l2_code=p2, l2_name=n2,
                                   l3_code=leaf, l3_name=n3, status="mapped", detail=f"SW2021 snapshot; source inclusion date={latest}; not historical reconstruction"))
    return output


def fetch_industries(transport: Transport, symbols: list[str], as_of: date) -> list[Industry]:
    assignments, assignment_raw = transport.get(SW_ASSIGNMENTS_URL)
    dictionary, dictionary_raw = transport.get(SW_DICTIONARY_URL)
    return parse_shenwan(assignments, dictionary, symbols, as_of, [assignment_raw, dictionary_raw])


def industry_summary(rows: list[Industry]) -> dict[str, Any]:
    return {"requested": len(rows), "status_counts": dict(Counter(row.status for row in rows)),
            "unresolved_symbols": [row.symbol for row in rows if row.status != "mapped"]}
