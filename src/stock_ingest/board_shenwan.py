"""Published Shenwan indices, independent of THS and Eastmoney taxonomies.

Source contracts: AKShare's upstream ``index/index_research_sw.py`` and the
Shenwan ``index_publish`` endpoints.  Transport archives the original bytes.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta

from .board_provider import (
    BoardProviderError, number, required_text, stock_symbol, validate_bars,
)


class ShenwanBoards:
    source = "shenwan"
    TYPES = {"industry_l1": "一级行业", "industry_l2": "二级行业", "industry_l3": "三级行业"}
    BASE_URL = "https://www.swsresearch.com/institute-sw/api/index_publish/"
    LIST_URL = BASE_URL + "current/"
    MEMBER_URL = BASE_URL + "details/component_stocks/"
    HISTORY_URL = BASE_URL + "trend/"
    ANALYSIS_URL = "https://www.swsresearch.com/institute-sw/api/index_analysis/index_analysis_report/"
    PAGE_SIZE = 100
    MAX_PAGES = 1000

    def __init__(self, transport):
        self.transport = transport
        self._history_cache = {}

    def _json(self, url, params):
        body, raw_id = self.transport.get(url, params=params)
        try:
            # Decode bytes directly: requests' guessed text encoding can corrupt
            # Chinese names even when the JSON document itself is valid UTF-8.
            value = json.loads(body)
        except (ValueError, UnicodeError, TypeError):
            raise BoardProviderError(f"Expected Shenwan JSON; raw={raw_id}") from None
        if not isinstance(value, dict) or str(value.get("code")) != "200":
            raise BoardProviderError(f"Shenwan rejected the dataset; raw={raw_id}")
        return value.get("data"), raw_id

    @staticmethod
    def _code(value):
        code = required_text(value)
        if not re.fullmatch(r"\d{6}", code):
            raise BoardProviderError("Invalid Shenwan index code")
        return code

    def _board_code(self, board):
        if board.get("source") != self.source or board.get("board_type") not in self.TYPES:
            raise BoardProviderError("Board does not belong to the Shenwan taxonomy")
        code = self._code(board.get("code"))
        if board["board_type"] == "industry_l3" and not code.startswith("85"):
            raise BoardProviderError("Shenwan third-level indices require their published 85xxxx code")
        return code

    def _pages(self, url, params, key):
        rows, raw_ids, seen = [], [], set()
        total = None
        for page in range(1, self.MAX_PAGES + 1):
            data, raw_id = self._json(url, {**params, "page": page, "page_size": self.PAGE_SIZE})
            raw_ids.append(raw_id)
            if not isinstance(data, dict):
                raise BoardProviderError("Malformed Shenwan page")
            count = data.get("count")
            if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
                raise BoardProviderError("Empty/invalid Shenwan total; retain prior snapshot")
            if total is not None and count != total:
                raise BoardProviderError("Shenwan list changed during pagination")
            total = count
            items = data.get("results")
            if not isinstance(items, list) or not items:
                raise BoardProviderError("Truncated Shenwan page")
            for item in items:
                if not isinstance(item, dict):
                    raise BoardProviderError("Malformed Shenwan row")
                identity = key(item) if callable(key) else required_text(item.get(key))
                if identity in seen:
                    raise BoardProviderError("Repeated Shenwan page/identity")
                seen.add(identity)
                rows.append(item)
            if len(rows) > total:
                raise BoardProviderError("Shenwan rows exceed reported total")
            if "next" not in data:
                raise BoardProviderError("Missing Shenwan pagination metadata")
            if len(rows) == total:
                if data["next"] is not None:
                    raise BoardProviderError("Shenwan next page conflicts with total")
                return rows, raw_ids
            if not isinstance(data["next"], str) or not data["next"].strip():
                raise BoardProviderError("Shenwan pagination ended before reported total")
        raise BoardProviderError("Shenwan pagination limit reached")

    def catalog(self, board_type):
        if board_type not in self.TYPES:
            raise BoardProviderError("Unsupported Shenwan board type")
        if board_type == "industry_l3":
            # current/ has no third-level catalog. The official daily analysis
            # table does list actually published L3 indices (including their
            # real 85xxxx codes), rather than merely classification entries.
            today = date.today()
            dates, discovery_raw = self._analysis_rows(
                "industry_l1", "801010", today - timedelta(days=31), today)
            latest = max(self._analysis_day(row.get("bargaindate")) for row in dates)
            rows, raw_ids = self._analysis_rows(board_type, "all", latest, latest)
            raw_ids = discovery_raw + raw_ids
            for row in rows:
                if (not self._code(row.get("swindexcode")).startswith("85")
                        or self._analysis_day(row.get("bargaindate")) != latest
                        or number(row.get("closeindex")) <= 0):
                    raise BoardProviderError("Invalid published Shenwan third-level index")
        else:
            rows, raw_ids = self._pages(self.LIST_URL,
                {"indextype": self.TYPES[board_type]}, "swindexcode")
        return [{"source": self.source, "board_type": board_type,
                 "code": self._code(row.get("swindexcode")),
                 "name": required_text(row.get("swindexname")), "raw_ids": raw_ids}
                for row in rows]

    def members(self, board):
        code = self._board_code(board)
        rows, raw_ids = self._pages(self.MEMBER_URL, {"swindexcode": code}, "stockcode")
        output = [{"symbol": stock_symbol(row.get("stockcode")),
                   "name": required_text(row.get("stockname"))} for row in rows]
        if len({row["symbol"] for row in output}) != len(output):
            raise BoardProviderError("Duplicate Shenwan constituent identity")
        return output, raw_ids

    def bars(self, board, start: date, end: date):
        code = self._board_code(board)
        if start > end or (end - start).days > 366:
            raise BoardProviderError("Request an ascending daily range of at most one year")
        if code not in self._history_cache:
            data, raw_id = self._json(self.HISTORY_URL, {"swindexcode": code, "period": "DAY"})
        else:
            data, raw_id = self._history_cache[code]
        # Unlike current/components, trend returns one complete, unpaginated
        # history array.  Do not add a client limit or accept an unknown wrapper.
        if not isinstance(data, list) or not data:
            raise BoardProviderError("Empty/malformed Shenwan history")
        rows, seen = [], set()
        for item in data:
            if not isinstance(item, dict) or item.get("swindexcode") != code:
                raise BoardProviderError("Shenwan history identity mismatch")
            try:
                day = date.fromisoformat(required_text(item.get("bargaindate")))
            except ValueError:
                raise BoardProviderError("Invalid Shenwan history date") from None
            if day in seen:
                raise BoardProviderError("Duplicate Shenwan history date")
            seen.add(day)
            # The endpoint always sends its complete history, including known
            # old source errors. Identity/date integrity applies to every row;
            # value validation applies only to the requested import window.
            if not start <= day <= end:
                continue
            # Validate supplied figures even while unit verification is pending.
            # Tushare sw_daily's ten-thousand units do NOT establish units for
            # this official endpoint; retain raw evidence instead of guessing.
            number(item.get("bargainamount"), optional=True)
            number(item.get("bargainsum"), optional=True)
            rows.append({"trade_date": day, "open": item.get("openindex"),
                "high": item.get("maxindex"), "low": item.get("minindex"),
                "close": item.get("closeindex"), "volume": None, "amount": None,
                "raw_ids": [raw_id]})
        if not rows:
            raise BoardProviderError("No Shenwan history in requested range; do not advance watermark")
        result = validate_bars(rows, start, end)
        # A collector visits multiple year windows for the same index. Reuse
        # that response within this run; never persist a stale network cache.
        self._history_cache = {code: (data, raw_id)}
        return result

    @staticmethod
    def _analysis_day(value):
        text = required_text(value)
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
                return date.fromisoformat(text)
            stamp = datetime.fromisoformat(text)
            if stamp.utcoffset() != timedelta(hours=8):
                raise ValueError("Expected source-local China date")
            return stamp.date()
        except ValueError:
            raise BoardProviderError("Invalid Shenwan analysis date") from None

    def _analysis_rows(self, board_type, code, start, end):
        rows, raw_ids = self._pages(self.ANALYSIS_URL,
            {"index_type": self.TYPES[board_type], "swindexcode": code, "type": "DAY",
             "start_date": start.isoformat(), "end_date": end.isoformat()},
            lambda row: (self._code(row.get("swindexcode")), self._analysis_day(row.get("bargaindate"))))
        for row in rows:
            if ((code != "all" and row.get("swindexcode") != code)
                    or not start <= self._analysis_day(row.get("bargaindate")) <= end):
                raise BoardProviderError("Shenwan analysis identity/date mismatch")
        return rows, raw_ids

    def close_observations(self, board, start: date, end: date):
        """Second official endpoint, not an independent index publisher.

        Missing sessions remain missing. The caller must compare each date and
        retain raw provenance before assigning any consistency status.
        """
        code = self._board_code(board)
        if start > end:
            raise BoardProviderError("Request an ascending analysis range")
        rows, raw_ids = self._analysis_rows(board["board_type"], code, start, end)
        output = []
        for row in rows:
            close = number(row.get("closeindex"))
            if close <= 0:
                raise BoardProviderError("Non-positive Shenwan analysis close")
            output.append({"trade_date": self._analysis_day(row["bargaindate"]),
                           "close": close, "raw_ids": raw_ids})
        return sorted(output, key=lambda row: row["trade_date"])
