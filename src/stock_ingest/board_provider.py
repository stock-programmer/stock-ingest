"""Sector adapters; identities and evidence stay within the index publisher."""
from __future__ import annotations

import json
import os
import re
from datetime import date
from decimal import Decimal, InvalidOperation


class BoardProviderError(ValueError):
    pass


def number(value, *, optional=False):
    if optional and (value is None or str(value).strip() in {"", "-", "--", "None"}):
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise BoardProviderError("Invalid numeric value") from None
    if not result.is_finite() or result < 0:
        raise BoardProviderError("Negative or non-finite index value")
    return result


def validate_bars(rows, start, end):
    seen = set()
    for row in rows:
        day = row["trade_date"]
        if day in seen or not start <= day <= end:
            raise BoardProviderError("Duplicate/out-of-range index date")
        seen.add(day)
        for key in ("open", "high", "low", "close", "volume", "amount"):
            row[key] = number(row.get(key), optional=key in {"volume", "amount"})
        if row["low"] <= 0 or not (row["low"] <= min(row["open"], row["close"])
                                   <= max(row["open"], row["close"]) <= row["high"]):
            raise BoardProviderError("Invalid index OHLC range")
    return sorted(rows, key=lambda row: row["trade_date"])


def stock_symbol(value):
    code = str(value).strip()
    if "." in code:
        code, suffix = code.split(".", 1)
        market = {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(suffix.upper())
    elif code.startswith("6"):
        market = "sh"
    elif code.startswith(("00", "30")):
        market = "sz"
    elif code.startswith(("4", "8", "92")):
        market = "bj"
    else:
        raise BoardProviderError("Unexpected non-A-share constituent code")
    patterns = {"sh": r"6\d{5}", "sz": r"(?:00|30)\d{4}", "bj": r"(?:[48]\d{5}|92\d{4})"}
    if market not in patterns or not re.fullmatch(patterns[market], code):
        raise BoardProviderError("Invalid constituent identity")
    return f"{market}.{code}"


def required_text(value):
    if not isinstance(value, str) or not value.strip() or "<" in value or value in {"-", "--"}:
        raise BoardProviderError("Missing/invalid name or code")
    return value.strip()


class EastmoneyBoards:
    source = "eastmoney"
    LIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
    HISTORY_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    TYPES = {"industry": "2", "concept": "3", "region": "1"}

    def __init__(self, transport):
        self.transport = transport

    def _board_code(self, board):
        if board.get("source") != self.source or board.get("board_type") not in self.TYPES:
            raise BoardProviderError("Board does not belong to the Eastmoney taxonomy")
        code = required_text(board.get("code"))
        if not re.fullmatch(r"BK\d{4,6}", code):
            raise BoardProviderError("Invalid Eastmoney board code")
        return code

    def _json(self, url, params):
        body, raw_id = self.transport.get(url, params=params, headers={
            "Referer": "https://quote.eastmoney.com/"})
        try:
            value = json.loads(body)
        except (ValueError, UnicodeError):
            raise BoardProviderError("Expected Eastmoney JSON; source response changed") from None
        if not isinstance(value, dict) or value.get("rc") != 0 or not isinstance(value.get("data"), dict):
            raise BoardProviderError(f"Eastmoney returned no valid dataset; raw={raw_id}")
        return value["data"], raw_id

    def _list(self, scope, fields):
        rows, raw_ids, seen = [], [], set()
        total = None
        for page in range(1, 1001):
            data, raw_id = self._json(self.LIST_URL, {"pn": page, "pz": 100, "po": 0,
                "np": 1, "fltt": 2, "invt": 2, "fid": "f12", "fs": scope, "fields": fields,
                "ut": "bd1d9ddb04089700cf9c27f6f7426281"})
            raw_ids.append(raw_id)
            count = data.get("total")
            if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
                raise BoardProviderError("Empty/invalid list total; retain prior snapshot")
            if total is not None and count != total:
                raise BoardProviderError("List changed during pagination; retry entire snapshot")
            total = count
            items = data.get("diff")
            if isinstance(items, dict):
                items = list(items.values())
            if not isinstance(items, list) or not items:
                raise BoardProviderError("Truncated list before reported total")
            for item in items:
                if not isinstance(item, dict):
                    raise BoardProviderError("Malformed list row")
                key = required_text(item.get("f12"))
                if key in seen:
                    raise BoardProviderError("Duplicate/repeated page; incomplete snapshot")
                seen.add(key)
                rows.append(item)
            if len(rows) > total:
                raise BoardProviderError("List exceeds reported total")
            if len(rows) == total:
                return rows, raw_ids
        raise BoardProviderError("Pagination limit reached")

    def catalog(self, board_type):
        if board_type not in self.TYPES:
            raise BoardProviderError("Unsupported board type")
        # The published quote page uses space-separated filters. A literal +
        # would be percent-encoded by requests and is not that wire contract.
        rows, raw_ids = self._list(f"m:90 t:{self.TYPES[board_type]} f:!50", "f12,f14")
        output = []
        for row in rows:
            code = required_text(row.get("f12"))
            if not re.fullmatch(r"BK\d{4,6}", code):
                raise BoardProviderError("Invalid Eastmoney board code")
            output.append({"source": self.source, "board_type": board_type, "code": code,
                "name": required_text(row.get("f14")), "raw_ids": raw_ids})
        return output

    def members(self, board):
        code = self._board_code(board)
        rows, raw_ids = self._list(f"b:{code} f:!50", "f12,f13,f14")
        output = [{"symbol": stock_symbol(row.get("f12")),
                   "name": required_text(row.get("f14"))} for row in rows]
        if len({row["symbol"] for row in output}) != len(output):
            raise BoardProviderError("Duplicate constituent identity")
        return output, raw_ids

    def bars(self, board, start, end):
        code = self._board_code(board)
        if start > end or (end - start).days > 366:
            raise BoardProviderError("Request an ascending daily range of at most one year")
        data, raw_id = self._json(self.HISTORY_URL, {"secid": f"90.{code}",
            "klt": 101, "fqt": 0, "beg": start.strftime("%Y%m%d"), "end": end.strftime("%Y%m%d"),
            "lmt": 10000, "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57", "ut": "fa5fd1943c7b386f172d6893dbfba10b"})
        if data.get("code") != code or data.get("market") != 90:
            raise BoardProviderError("History response belongs to a different index")
        klines = data.get("klines")
        if not isinstance(klines, list) or not klines:
            raise BoardProviderError("Missing/empty index klines; do not advance watermark")
        rows = []
        for line in klines:
            values = line.split(",") if isinstance(line, str) else []
            if len(values) != 7:
                raise BoardProviderError("Unexpected index kline schema")
            try:
                day = date.fromisoformat(values[0])
            except ValueError:
                raise BoardProviderError("Invalid index date") from None
            volume = number(values[5], optional=True)
            rows.append({"trade_date": day, "open": values[1], "close": values[2],
                "high": values[3], "low": values[4], "volume": volume * 100 if volume is not None else None,
                "amount": values[6], "raw_ids": [raw_id]})
        return validate_bars(rows, start, end)


class ThsBoards:
    """Tushare THS access; secret tokens are never archived or logged."""
    source = "ths"
    TYPES = {"industry": "I", "concept": "N", "region": "R"}
    URL = "https://api.tushare.pro"

    def __init__(self, transport, token=None):
        self.transport = transport
        self.token = token or os.environ.get("TUSHARE_TOKEN")
        if not self.token:
            raise BoardProviderError("THS requires TUSHARE_TOKEN with ths_index/ths_daily/ths_member access")

    def _query(self, api_name, params, fields, limit):
        def request():
            try:
                response = self.transport.session.post(self.URL, json={"api_name": api_name,
                    "token": self.token, "params": params, "fields": fields}, allow_redirects=False,
                    timeout=(min(10, self.transport.timeout_seconds), self.transport.timeout_seconds))
                if response.status_code != 200:
                    raise BoardProviderError("Tushare HTTP request failed")
                value = response.json()
            except Exception:
                raise BoardProviderError("Tushare request failed; check network and access") from None
            if not isinstance(value, dict) or value.get("code") != 0:
                raise BoardProviderError("Tushare rejected the dataset request; check token permissions/quota")
            data = value.get("data")
            if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                raise BoardProviderError("Malformed Tushare table")
            return data
        data, raw_id = self.transport.call("tushare", api_name, params, request)
        columns = data.get("fields")
        if (not isinstance(columns, list) or len(columns) != len(set(columns))
                or not set(fields.split(",")) <= set(columns)):
            raise BoardProviderError("Missing Tushare fields")
        items = data["items"]
        if len(items) >= limit:
            raise BoardProviderError("Possible Tushare row-limit truncation; refuse publication")
        if any(not isinstance(row, list) or len(row) != len(columns) for row in items):
            raise BoardProviderError("Invalid Tushare row width")
        return [dict(zip(columns, row)) for row in items], [raw_id]

    def catalog(self, board_type):
        rows, raw_ids = self._query("ths_index", {"exchange": "A", "type": self.TYPES[board_type]},
                                   "ts_code,name", 5000)
        output, seen = [], set()
        for row in rows:
            code = required_text(row.get("ts_code"))
            if not re.fullmatch(r"\d{6}\.TI", code) or code in seen:
                raise BoardProviderError("Invalid/duplicate THS index code")
            seen.add(code)
            output.append({"source": self.source, "board_type": board_type, "code": code,
                           "name": required_text(row.get("name")), "raw_ids": raw_ids})
        if not output:
            raise BoardProviderError("Empty THS catalog")
        return output

    def members(self, board):
        rows, raw_ids = self._query("ths_member", {"ts_code": board["code"]},
                                   "ts_code,con_code,con_name", 5000)
        output = []
        for row in rows:
            if row.get("ts_code") != board["code"]:
                raise BoardProviderError("THS member response identity mismatch")
            output.append({"symbol": stock_symbol(row.get("con_code")), "name": required_text(row.get("con_name"))})
        if not output or len({row["symbol"] for row in output}) != len(output):
            raise BoardProviderError("Empty/duplicate THS members")
        return output, raw_ids

    def bars(self, board, start, end):
        if start > end or (end-start).days > 366:
            raise BoardProviderError("Request at most one year at a time")
        rows, raw_ids = self._query("ths_daily", {"ts_code": board["code"],
            "start_date": start.strftime("%Y%m%d"), "end_date": end.strftime("%Y%m%d")},
            "ts_code,trade_date,open,high,low,close,vol", 3000)
        output = []
        for row in rows:
            if row.get("ts_code") != board["code"]:
                raise BoardProviderError("THS history identity mismatch")
            day = date.fromisoformat(str(row["trade_date"]))
            volume = number(row.get("vol"), optional=True)
            output.append({"trade_date": day, **{key: row[key] for key in ("open", "high", "low", "close")},
                "volume": volume * 100 if volume is not None else None, "amount": None, "raw_ids": raw_ids})
        return validate_bars(output, start, end)
