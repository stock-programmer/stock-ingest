"""THS's publicly served index pages and original annual index candles.

No synthetic index, guessed web-id mapping, cookies or challenge bypass. The
HTML catalog and JSONP payload are retained by the shared archival transport.
"""
from __future__ import annotations

import json
import re
from datetime import date
from html.parser import HTMLParser

from .board_provider import BoardProviderError, number, required_text, validate_bars
from .transport import SourceError


class _Node:
    def __init__(self, tag, attrs=()):
        self.tag, self.attrs, self.children = tag, dict(attrs), []

    @property
    def text(self):
        return "".join(child.text if isinstance(child, _Node) else child for child in self.children)

    def find(self, tag=None, **attrs):
        result = []
        for child in self.children:
            if isinstance(child, _Node):
                if (tag is None or child.tag == tag) and all(
                    (value in child.attrs.get(key, "").split() if key == "class"
                     else child.attrs.get(key) == value) for key, value in attrs.items()):
                    result.append(child)
                result.extend(child.find(tag, **attrs))
        return result


class _HTML(HTMLParser):
    VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}

    def __init__(self, body):
        super().__init__(convert_charrefs=True)
        self.root = _Node("root")
        self.stack = [self.root]
        charset = re.search(rb"charset\s*=\s*[\"']?([a-zA-Z0-9_-]+)", body[:5000], re.I)
        encoding = charset.group(1).decode("ascii").lower() if charset else "utf-8"
        if encoding in {"gbk", "gb2312"}:
            encoding = "gb18030"
        if encoding not in {"utf-8", "utf8", "gb18030"}:
            raise BoardProviderError("Unexpected THS HTML encoding")
        try:
            self.feed(body.decode(encoding))
            self.close()
        except UnicodeError:
            raise BoardProviderError("Invalid THS page encoding") from None

    def handle_starttag(self, tag, attrs):
        node = _Node(tag, attrs)
        self.stack[-1].children.append(node)
        if tag not in self.VOID:
            self.stack.append(node)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.VOID:
            self.handle_endtag(tag)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, 0, -1):
            if self.stack[index].tag == tag:
                del self.stack[index:]
                break

    def handle_data(self, data):
        self.stack[-1].children.append(data)


class ThsPublicBoards:
    source = "ths"
    TYPES = {"industry": "thshy", "concept": "gn"}
    BASE_URL = "https://q.10jqka.com.cn/"
    HISTORY_URL = "https://d.10jqka.com.cn/v4/line/bk_{code}/01/{period}.js"
    # A plain request to the site's second member page returns HTTP 401. Do
    # not claim a first page is a complete snapshot or manufacture a bypass.
    supports_members = False

    def __init__(self, transport):
        self.transport = transport
        self.catalog_coverage = {}
        self._year_cache = {}
        self._last_cache = {}
        self._concept_detail_cache = {}
        self._concept_blocked_status = None

    @staticmethod
    def _code(value):
        code = required_text(value)
        if not re.fullmatch(r"88\d{4}\.TI", code):
            raise BoardProviderError("THS requires the published 88xxxx.TI index code")
        return code[:6]

    def _board_code(self, board):
        if board.get("source") != self.source or board.get("board_type") not in self.TYPES:
            raise BoardProviderError("Board does not belong to the THS taxonomy")
        return self._code(board.get("code"))

    def _html(self, path):
        body, raw_id = self.transport.get(self.BASE_URL + path,
            headers={"Referer": self.BASE_URL})
        try:
            document = _HTML(body).root
            if not document.find("html") or not document.find("body"):
                raise BoardProviderError("Expected a complete THS page; retain prior catalog")
        except BoardProviderError as error:
            error.raw_id = raw_id
            raise
        return document, raw_id

    @staticmethod
    def _inputs(document, key):
        nodes = document.find("input", id=key)
        if len(nodes) != 1 or not isinstance(nodes[0].attrs.get("value"), str):
            raise BoardProviderError(f"Missing/duplicate THS {key} metadata")
        return nodes[0].attrs["value"]

    @staticmethod
    def _links(document, board_type):
        containers = document.find("div", **{"class": "cate_inner"})
        if len(containers) != 1:
            raise BoardProviderError("Missing/duplicate THS category menu")
        scope = ThsPublicBoards.TYPES[board_type]
        output = {}
        for link in containers[0].find("a"):
            match = re.fullmatch(r"(?:https?:)?//q\.10jqka\.com\.cn/" + scope + r"/detail/code/(\d{6})/", link.attrs.get("href", ""))
            if not match:
                raise BoardProviderError("Unexpected THS category link")
            code, name = match.group(1), required_text(link.text)
            if code in output:
                raise BoardProviderError("Duplicate THS category identity")
            output[code] = name
        if not output:
            raise BoardProviderError("Empty THS category menu")
        return output

    @classmethod
    def _detail_identity(cls, document, expected_code=None):
        code = cls._inputs(document, "clid")
        cls._code(code + ".TI")
        if expected_code is not None and code != expected_code:
            raise BoardProviderError("THS detail response identity mismatch")
        quotes = document.find("div", **{"class": "board-hq"})
        headings = quotes[0].find("h3") if len(quotes) == 1 else []
        if len(headings) != 1 or not headings[0].text.strip().endswith(code):
            raise BoardProviderError("Missing THS published index name")
        return code, required_text(headings[0].text.strip()[:-6])

    def _concept_detail(self, web_id):
        # Both failures and successes are reused only within this provider run.
        # A catalog retry must not repeatedly hit a denied or broken detail.
        if web_id not in self._concept_detail_cache:
            raw_id = None
            try:
                document, raw_id = self._html(f"gn/detail/code/{web_id}/")
                code, name = self._detail_identity(document)
                self._concept_detail_cache[web_id] = {
                    "code": code, "name": name, "raw_id": raw_id}
            except (BoardProviderError, SourceError) as error:
                status = getattr(error, "http_status", None)
                self._concept_detail_cache[web_id] = {"error": {
                    "web_id": web_id, "error_type": type(error).__name__,
                    "reason": str(error), "http_status": status,
                    "raw_id": getattr(error, "raw_id", None) or raw_id}}
                if status in {401, 403, 429}:
                    self._concept_blocked_status = status
        return self._concept_detail_cache[web_id]

    def catalog(self, board_type):
        if board_type not in self.TYPES:
            raise BoardProviderError("Unsupported THS public board type")
        path = "thshy/detail/code/881281/" if board_type == "industry" else "gn/"
        document, raw_id = self._html(path)
        links = self._links(document, board_type)
        row_raw_ids = {}
        if board_type == "industry":
            rows = [(code, name) for code, name in links.items()]
            # The public menu contains the main industries, not THS's full
            # subindustry universe. Resolving every menu link therefore does
            # not establish complete coverage of the publisher's taxonomy.
            self.catalog_coverage[board_type] = {"scope": "published_industry_menu",
                "coverage_scope": "public_industry_menu", "scope_complete": True,
                "mapped_count": len(rows), "menu_count": len(links), "complete": False,
                "reason": "public_menu_excludes_subindustry_catalog",
                "excludes_unlisted_subindustries": True, "raw_ids": [raw_id]}
        else:
            try:
                mapping = json.loads(self._inputs(document, "gnSection"))
            except (ValueError, TypeError):
                raise BoardProviderError("Invalid THS concept mapping") from None
            if not isinstance(mapping, dict) or not mapping:
                raise BoardProviderError("Empty THS concept mapping")
            rows, seen, mapped_web_ids = [], {}, set()
            for value in mapping.values():
                if not isinstance(value, dict):
                    raise BoardProviderError("Malformed THS concept identity")
                code = required_text(value.get("platecode"))
                name = required_text(value.get("platename"))
                self._code(code + ".TI")
                if code in seen:
                    raise BoardProviderError("Duplicate THS concept index code")
                seen[code] = name
                web_id = value.get("cid")
                if web_id in links:
                    if links[web_id] != name:
                        raise BoardProviderError("THS concept mapping/name mismatch")
                    mapped_web_ids.add(web_id)
                rows.append((code, name))
            errors, detail_raw_ids = [], []
            missing_ids = [web_id for web_id in links if web_id not in mapped_web_ids]
            for web_id in missing_ids:
                if self._concept_blocked_status is not None and web_id not in self._concept_detail_cache:
                    continue
                detail = self._concept_detail(web_id)
                if "error" in detail:
                    errors.append(detail["error"])
                    continue
                code, name = detail["code"], detail["name"]
                if name != links[web_id] or (code in seen and seen[code] != name):
                    errors.append({"web_id": web_id, "error_type": "BoardProviderError",
                        "reason": "THS detail/menu identity or name mismatch",
                        "http_status": None, "raw_id": detail["raw_id"]})
                    continue
                if code not in seen:
                    rows.append((code, name))
                    seen[code] = name
                    row_raw_ids[code] = [raw_id, detail["raw_id"]]
                mapped_web_ids.add(web_id)
                detail_raw_ids.append(detail["raw_id"])
            # Preserve verified entries even when a later detail is unavailable.
            # Coverage and archived failures explain exactly what remains.
            self.catalog_coverage[board_type] = {"scope": "published_concept_mapping",
                "mapped_count": len(rows), "menu_count": len(links),
                "unmapped_menu_count": len(set(links) - mapped_web_ids),
                "unmapped_menu_codes": [web_id for web_id in links if web_id not in mapped_web_ids],
                "detail_attempt_count": len(self._concept_detail_cache),
                "stopped_http_status": self._concept_blocked_status, "errors": errors,
                "complete": len(mapped_web_ids) == len(links),
                "raw_ids": [raw_id] + detail_raw_ids}
        return [{"source": self.source, "board_type": board_type,
                 "code": self._code(code + ".TI") + ".TI", "name": name,
                 "raw_ids": row_raw_ids.get(code, [raw_id])} for code, name in rows]

    def extra_catalog(self, codes):
        """Verify explicitly requested indices absent from the website menu.

        The page identifies them as industry indices; no unsupported hierarchy
        level is inferred from the numeric code.
        """
        output, seen = [], set()
        for value in codes:
            code = self._code(value if str(value).endswith(".TI") else str(value) + ".TI")
            if code in seen:
                raise BoardProviderError("Duplicate extra THS index")
            seen.add(code)
            document, raw_id = self._html(f"thshy/detail/code/{code}/")
            _, name = self._detail_identity(document, code)
            output.append({"source": self.source, "board_type": "industry",
                           "code": code + ".TI", "name": name, "raw_ids": [raw_id]})
        self.catalog_coverage["extra_industry"] = {"scope": "explicitly_requested_published_indices",
            "coverage_scope": "explicitly_requested_indices", "scope_complete": True,
            "mapped_count": len(output), "complete": False,
            "reason": "supplementary_indices_do_not_establish_full_subindustry_catalog"}
        return output

    def members(self, board):
        self._board_code(board)
        raise BoardProviderError("THS public member pagination is unavailable without additional access; do not publish a partial snapshot")

    def _candles(self, code, period):
        body, raw_id = self.transport.get(self.HISTORY_URL.format(code=code, period=period),
                                         headers={"Referer": self.BASE_URL})
        try:
            text = body.decode("utf-8").strip()
        except UnicodeError:
            raise BoardProviderError("Invalid THS candle encoding") from None
        callback = f"quotebridge_v4_line_bk_{code}_01_{period}"
        match = re.fullmatch(re.escape(callback) + r"\((.*)\);?", text, re.S)
        if not match:
            raise BoardProviderError("THS JSONP index/period identity mismatch")
        try:
            payload = json.loads(match.group(1))
        except ValueError:
            raise BoardProviderError("Expected THS JSONP data") from None
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), str) or not payload["data"]:
            raise BoardProviderError("Empty/malformed THS candle dataset")
        rows, seen = [], set()
        for line in payload["data"].split(";"):
            values = line.split(",")
            if len(values) not in {11, 12} or not re.fullmatch(r"\d{8}", values[0]):
                raise BoardProviderError("Unexpected THS index candle schema")
            try:
                day = date.fromisoformat(values[0])
            except ValueError:
                raise BoardProviderError("Invalid THS candle date") from None
            if day in seen or (period != "last" and day.year != period):
                raise BoardProviderError("Duplicate/wrong-year THS index date")
            seen.add(day)
            number(values[5], optional=True)
            number(values[6], optional=True)
            rows.append({"trade_date": day, "open": values[1], "high": values[2],
                         "low": values[3], "close": values[4], "volume": None, "amount": None,
                         "raw_ids": [raw_id]})
        return rows, payload, raw_id

    def _last(self, code):
        if code not in self._last_cache:
            # The collector imports all windows for one index consecutively.
            # Bound memory to that index, rather than retaining every board.
            self._last_cache.clear()
            self._year_cache.clear()
            rows, payload, raw_id = self._candles(code, "last")
            if (isinstance(payload.get("num"), bool) or payload.get("num") != len(rows)
                    or not isinstance(payload.get("year"), dict)):
                raise BoardProviderError("THS recent candle count/annual metadata mismatch")
            required_text(payload.get("name"))
            self._last_cache[code] = (rows, payload, raw_id)
        return self._last_cache[code]

    def bars(self, board, start, end):
        code = self._board_code(board)
        if start > end or (end - start).days > 366:
            raise BoardProviderError("Request an ascending daily range of at most one year")
        _, metadata, _ = self._last(code)
        output = []
        for year in range(start.year, end.year + 1):
            key = (code, year)
            if key not in self._year_cache:
                rows, _, _ = self._candles(code, year)
                count = metadata["year"].get(str(year))
                if isinstance(count, bool) or not isinstance(count, int) or count != len(rows):
                    raise BoardProviderError("THS annual history count mismatch; do not accept truncated data")
                self._year_cache[key] = rows
            output.extend(dict(row) for row in self._year_cache[key] if start <= row["trade_date"] <= end)
        if not output:
            raise BoardProviderError("No THS history in requested range; do not advance watermark")
        return validate_bars(output, start, end)

    def close_observations(self, board, start, end):
        code = self._board_code(board)
        if start > end:
            raise BoardProviderError("Request an ascending observation range")
        rows, _, _ = self._last(code)
        output = []
        for row in rows:
            if start <= row["trade_date"] <= end:
                close = number(row["close"])
                if close <= 0:
                    raise BoardProviderError("Non-positive THS observation close")
                output.append({"trade_date": row["trade_date"], "close": close,
                               "raw_ids": row["raw_ids"]})
        return sorted(output, key=lambda row: row["trade_date"])
