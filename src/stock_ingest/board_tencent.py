"""Tencent distribution channel for the published Shenwan index family.

This is a second supplier of the same indices, not a new taxonomy.  Identity
must first be observed in Tencent's native catalogue.  Only the level-two
catalogue contract has been established; other levels fail explicitly.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime

from .board_provider import BoardProviderError, number, required_text, validate_bars


class TencentShenwanChannel:
    source = "shenwan"
    channel = "tencent_shenwan"
    source_family = "tencent"
    TYPES = {"industry_l2": "01/averatio"}
    LIST_URL = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/mktHs/rank"
    HISTORY_URL = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    PAGE_SIZE = 200
    MAX_PAGES = 20
    MAX_ROWS = 640

    def __init__(self, transport):
        self.transport = transport
        self._catalogs = {}

    def _json(self, url, params):
        body, raw_id = self.transport.get(url, params=params, headers={
            "Referer": "https://stockapp.finance.qq.com/mstats/"})
        # Both escaped-JSON catalogues and GBK quote names are observed.  Never
        # accept replacement characters from a guessed requests text encoding.
        try:
            try:
                text = body.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = body.decode("gbk")
            value = json.loads(text)
        except (ValueError, UnicodeError, TypeError, AttributeError):
            raise BoardProviderError(f"Expected Tencent JSON; raw={raw_id}") from None
        if not isinstance(value, dict) or type(value.get("code")) is not int or value["code"] != 0:
            raise BoardProviderError(f"Tencent rejected the dataset; raw={raw_id}")
        if value.get("msg") not in ("", "ok"):
            raise BoardProviderError(f"Tencent response reports an error; raw={raw_id}")
        return value.get("data"), raw_id

    @staticmethod
    def _text(value):
        text = required_text(value)
        if "\ufffd" in text:
            raise BoardProviderError("Corrupt Tencent identity text")
        return text

    def catalog(self, board_type):
        if board_type not in self.TYPES:
            raise BoardProviderError("Tencent Shenwan catalogue contract is established only for industry_l2")
        rows, raw_ids, seen = [], [], set()
        # The endpoint has no total count.  Confirm an empty terminal page even
        # after a short page; do not assume the server honoured the page size.
        for page in range(1, self.MAX_PAGES + 1):
            data, raw_id = self._json(self.LIST_URL, {
                "l": self.PAGE_SIZE, "p": page, "t": self.TYPES[board_type],
                "ordertype": "", "o": 0})
            raw_ids.append(raw_id)
            if not isinstance(data, list) or len(data) > self.PAGE_SIZE:
                raise BoardProviderError("Malformed/oversized Tencent catalogue page")
            if not data:
                if not rows:
                    raise BoardProviderError("Empty Tencent catalogue; retain prior snapshot")
                for row in rows:
                    row["raw_ids"] = list(raw_ids)
                self._catalogs[board_type] = {row["code"]: dict(row) for row in rows}
                return rows
            for item in data:
                if not isinstance(item, dict):
                    raise BoardProviderError("Malformed Tencent catalogue row")
                native = self._text(item.get("bd_code"))
                match = re.fullmatch(r"pt01(801\d{3})", native)
                if match is None:
                    raise BoardProviderError("Unknown Tencent/Shenwan catalogue identity")
                code = match[1]
                if code in seen:
                    raise BoardProviderError("Repeated Tencent catalogue page/identity")
                seen.add(code)
                rows.append({"source": self.source, "board_type": board_type,
                             "code": code, "name": self._text(item.get("bd_name")),
                             "native_code": native, "channel": self.channel,
                             "source_family": self.source_family})
        raise BoardProviderError("Tencent catalogue pagination limit reached")

    def _identity(self, board):
        if board.get("source") != self.source or board.get("board_type") not in {"industry_l1", "industry_l2"}:
            raise BoardProviderError("Board does not belong to Shenwan industry levels one/two")
        code = self._text(board.get("code"))
        if not re.fullmatch(r"801\d{3}", code):
            raise BoardProviderError("Invalid Shenwan index code")
        kind = board["board_type"]
        if kind not in self._catalogs:
            self.catalog(kind)
        observed = self._catalogs[kind].get(code)
        if observed is None:
            raise BoardProviderError("Shenwan index absent from Tencent native catalogue")
        if self._text(board.get("name")) != observed["name"]:
            raise BoardProviderError("Tencent catalogue/index name mismatch")
        return observed

    @staticmethod
    def _day(value):
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise BoardProviderError("Invalid Tencent history date")
        try:
            return date.fromisoformat(value)
        except ValueError:
            raise BoardProviderError("Invalid Tencent history date") from None

    def bars(self, board, start: date, end: date):
        if start > end or (end - start).days > 366:
            raise BoardProviderError("Request an ascending daily range of at most one year")
        observed = self._identity(board)
        native = observed["native_code"]
        # Request more trading rows than there can be in the allowed window.
        # The server can ignore start, so retain raw bytes and filter locally.
        data, raw_id = self._json(self.HISTORY_URL, {
            "param": f"{native},day,{start.isoformat()},{end.isoformat()},{self.MAX_ROWS},"})
        if not isinstance(data, dict) or set(data) != {native} or not isinstance(data[native], dict):
            raise BoardProviderError("Tencent history response identity mismatch")
        entry = data[native]
        quotes = entry.get("qt")
        quote = quotes.get(native) if isinstance(quotes, dict) else None
        if not isinstance(quote, list) or len(quote) < 31 or quote[2] != native[2:]:
            raise BoardProviderError("Tencent quote identity mismatch")
        if self._text(quote[1]) != observed["name"]:
            raise BoardProviderError("Tencent quote name mismatch")
        stamp = quote[30]
        if not isinstance(stamp, str) or not re.fullmatch(r"\d{14}", stamp):
            raise BoardProviderError("Invalid Tencent quote timestamp")
        try:
            quote_day = datetime.strptime(stamp, "%Y%m%d%H%M%S").date()
        except ValueError:
            raise BoardProviderError("Invalid Tencent quote timestamp") from None
        day_rows = entry.get("day")
        if not isinstance(day_rows, list) or not day_rows or len(day_rows) > self.MAX_ROWS:
            raise BoardProviderError("Empty/malformed/oversized Tencent daily history")
        rows, seen = [], set()
        evidence = list(dict.fromkeys([*observed["raw_ids"], raw_id]))
        for item in day_rows:
            if not isinstance(item, list) or len(item) < 6:
                raise BoardProviderError("Malformed Tencent daily row")
            day = self._day(item[0])
            if day in seen or day > quote_day:
                raise BoardProviderError("Duplicate Tencent date or history newer than quote timestamp")
            seen.add(day)
            if not start <= day <= end:
                continue
            # Native sector volume/amount units have not been independently
            # established.  Validate supplied values but do not invent units.
            number(item[5], optional=True)
            if len(item) > 8:
                number(item[8], optional=True)
            rows.append({"trade_date": day, "open": item[1], "close": item[2],
                         "high": item[3], "low": item[4], "volume": None,
                         "amount": None, "raw_ids": list(evidence)})
        if len(day_rows) == self.MAX_ROWS and min(seen) > start:
            raise BoardProviderError("Tencent daily history reached the row limit before requested start; possible truncation")
        if not rows:
            raise BoardProviderError("No Tencent daily history in requested range; do not advance watermark")
        # Expected trading dates / source comparisons belong to the shared
        # validator.  A successful HTTP response alone never proves coverage.
        return validate_bars(rows, start, end)

    def close(self):
        pass
