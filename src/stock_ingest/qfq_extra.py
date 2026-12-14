"""Additional qfq sources with explicit upstream formula and evidence.

Sina's own chart SDK divides each raw OHLC by the date's qfq.js factor.
The algorithm is fixed before looking at peers. It is not guaranteed to match
Tencent/EastMoney or BaoStock: the publication layer must still compare prices.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
import re

from .models import Bar, Batch
from .providers import (ProviderError, SinaProvider, _date, _decimal, _range,
                        _symbol, _window_metadata)


SINA_FORMULA_SOURCE = "https://finance.sina.com.cn/sinafinancesdk/js/chart/h5k.js"
SINA_REFERENCE_SOURCE = "https://github.com/akfamily/akshare/blob/main/akshare/stock/stock_zh_a_sina.py"
SOHU_CONTRACT_SOURCE = "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.12/js/biz/kline.min.js"
PRICE_QUANTUM = Decimal("0.01")


def parse_sina_qfq_factors(body: bytes, symbol: str) -> list[tuple[date, Decimal]]:
    """Parse data only; never eval the JavaScript response or its trailing code."""
    key = _symbol(symbol)
    try:
        text = body.decode("utf-8-sig")
    except UnicodeError as exc:
        raise ProviderError("Sina factor response is not UTF-8") from exc
    match = re.match(r"\s*var\s+" + re.escape(key) + r"qfq\s*=\s*", text)
    if not match:
        raise ProviderError("Sina factor response identity or qfq basis mismatch")
    try:
        payload, offset = json.JSONDecoder().raw_decode(text[match.end():])
    except json.JSONDecodeError as exc:
        raise ProviderError("Sina qfq factor payload is not valid JSON") from exc
    trailing = text[match.end() + offset:].strip().lstrip(";").strip()
    # The official response includes a variable opaque block comment. Reject
    # other script content so payload boundaries remain explicit and testable.
    if trailing and not re.fullmatch(r"/\*[\s\S]*\*/", trailing):
        raise ProviderError("Unexpected trailing content in Sina factor response")
    if (not isinstance(payload, dict) or not isinstance(payload.get("data"), list)
            or not payload["data"]):
        raise ProviderError("Sina qfq factors are unavailable; raw fallback is forbidden")
    rows = payload["data"]
    if str(payload.get("total")) != str(len(rows)):
        raise ProviderError("Sina qfq factor count is incomplete")
    result, seen = [], set()
    for row in rows:
        if isinstance(row, dict):
            day, factor = _date(row.get("d")), _decimal(row.get("f"), "qfq_factor")
        elif isinstance(row, list) and len(row) == 2:
            day, factor = _date(row[0]), _decimal(row[1], "qfq_factor")
        else:
            raise ProviderError("Sina malformed qfq factor row")
        if day in seen or factor <= 0:
            raise ProviderError("Sina qfq factor dates must be unique and factors positive")
        seen.add(day)
        result.append((day, factor))
    result.sort()
    if result[-1][1] != 1:
        raise ProviderError("Sina latest qfq factor must be normalized to one")
    return result


def apply_sina_qfq_factors(raw: Batch, factors: list[tuple[date, Decimal]], factor_raw_ids: list[str]) -> Batch:
    if (raw.source != "sina" or raw.metadata.get("adjustment") != "unadjusted"
            or not raw.raw_ids or not factor_raw_ids):
        raise ProviderError("Sina qfq requires archived Sina raw prices and factor evidence")
    dates = [day for day, _ in factors]
    bars = []
    for bar in raw.bars:
        index = bisect_right(dates, bar.date) - 1
        if index < 0:
            raise ProviderError(f"No effective Sina qfq factor for {bar.date}")
        factor = factors[index][1]
        try:
            prices = [(getattr(bar, field) / factor).quantize(PRICE_QUANTUM, rounding=ROUND_HALF_UP)
                      for field in ("open", "high", "low", "close")]
        except (InvalidOperation, ZeroDivisionError) as exc:
            raise ProviderError("Sina adjusted price cannot be normalized") from exc
        bars.append(Bar(bar.date, *prices))
    metadata = dict(raw.metadata)
    metadata.update(adjustment="qfq", source_family="sina", price_basis_check="sina_qfq_factor",
                    adjustment_anchor="provider_latest_at_fetch", price_only=True,
                    price_convention="multiplicative", price_resolution="0.01", rounding="ROUND_HALF_UP",
                    formula="raw_ohlc / effective_sina_qfq_factor",
                    factor_raw_ids=list(factor_raw_ids), raw_price_ids=list(raw.raw_ids),
                    factor_dates=[str(day) for day, _ in factors],
                    source_basis=SINA_FORMULA_SOURCE, reference_source=SINA_REFERENCE_SOURCE)
    return Batch("sina", raw.symbol, bars, [*raw.raw_ids, *factor_raw_ids], metadata)


class SinaQfqProvider:
    source = "sina"

    def __init__(self, transport):
        self.transport = transport
        self.raw_provider = SinaProvider(transport)

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        key = _symbol(symbol)
        # SinaProvider enforces its documented recent-window limit. A request
        # beyond that limit fails explicitly; it never publishes a short tail.
        raw = self.raw_provider.fetch(symbol, start, end)
        body, raw_id = self.transport.get(
            f"https://finance.sina.com.cn/realstock/company/{key}/qfq.js",
            headers={"Referer": f"https://finance.sina.com.cn/realstock/company/{key}/nc.shtml"})
        factors = parse_sina_qfq_factors(body, symbol)
        return apply_sina_qfq_factors(raw, factors, [raw_id])

    def close(self):
        self.raw_provider.close()


def parse_sohu_qfq(body: bytes, symbol: str, start: date, end: date,
                   raw_ids: list[str]) -> Batch:
    """Select the official chart's dataDiv series, never its raw dataBasic.

    The chart SDK names dataDiv as 前复权 and specifies the row order as
    date, open, close, high, low. The endpoint returns its entire daily history;
    requested-window completeness is still checked against the exchange calendar.
    """
    _symbol(symbol)
    _range(start, end)
    try:
        text = body.decode("utf-8-sig")
    except UnicodeError as exc:
        raise ProviderError("Sohu qfq response is not UTF-8") from exc
    match = re.match(r"\s*quote_d_dividend\s*\(\s*", text)
    if not match:
        raise ProviderError("Sohu qfq callback contract mismatch")
    try:
        payload, offset = json.JSONDecoder(parse_float=Decimal).raw_decode(text[match.end():])
    except json.JSONDecodeError as exc:
        raise ProviderError("Sohu qfq payload is not valid JSON") from exc
    if not re.fullmatch(r"\s*\)\s*;?\s*", text[match.end() + offset:]):
        raise ProviderError("Unexpected trailing content in Sohu qfq response")
    if (not isinstance(payload, dict) or str(payload.get("status")) != "0"
            or payload.get("type") != "quote_day"):
        raise ProviderError("Sohu qfq daily response status or series type mismatch")
    rows, dividends = payload.get("dataDiv"), payload.get("dividend")
    if not isinstance(rows, list):
        raise ProviderError("Sohu dataDiv qfq series is missing; raw fallback is forbidden")
    if not isinstance(dividends, list):
        raise ProviderError("Sohu dividend identity evidence is malformed")
    expected_code = "cn_" + symbol[3:]
    if any(not isinstance(item, dict) or item.get("code") != expected_code for item in dividends):
        raise ProviderError("Sohu dividend response security identity mismatch")
    bars, dates, seen = [], [], set()
    for row in rows:
        if (not isinstance(row, list) or len(row) < 5 or not isinstance(row[0], str)
                or not re.fullmatch(r"\d{8}", row[0])):
            raise ProviderError("Sohu malformed qfq daily row")
        day = _date(f"{row[0][:4]}-{row[0][4:6]}-{row[0][6:]}")
        dates.append(day)
        if not start <= day <= end:
            continue
        if day in seen:
            raise ProviderError("Sohu duplicate qfq daily date")
        seen.add(day)
        try:
            prices = [_decimal(row[index], field).quantize(PRICE_QUANTUM, rounding=ROUND_HALF_UP)
                      for index, field in ((1, "open"), (3, "high"), (4, "low"), (2, "close"))]
        except InvalidOperation as exc:
            raise ProviderError("Sohu qfq price cannot be normalized") from exc
        bar = Bar(day, *prices)
        if not bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high:
            raise ProviderError("Sohu qfq OHLC ordering is invalid")
        bars.append(bar)
    metadata = _window_metadata(dates, start, end)
    metadata.update(adjustment="qfq", requested_adjust="qfq", source_family="sohu",
                    price_basis_check="sohu_qfq_contract", response_series="dataDiv",
                    adjustment_anchor="provider_latest_at_fetch", price_only=True,
                    price_resolution="0.01", rounding="ROUND_HALF_UP",
                    identity_check=("response_dividend_cn_code" if dividends else "request_url_cn_code"),
                    identity_code=expected_code, source_basis=SOHU_CONTRACT_SOURCE,
                    endpoint_scope="entire_daily_history")
    return Batch("sohu", symbol, sorted(bars, key=lambda bar: bar.date), list(raw_ids), metadata)


class SohuQfqProvider:
    source = "sohu"

    def __init__(self, transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        _symbol(symbol)
        _range(start, end)
        code = symbol[3:]
        body, raw_id = self.transport.get(
            f"https://hq.stock.sohu.com/mkline/cn/{code[3:]}/cn_{code}-10_2.html",
            headers={"Referer": f"https://q.stock.sohu.com/cn/{code}/index.shtml"})
        return parse_sohu_qfq(body, symbol, start, end, [raw_id])

    def close(self):
        pass


def extra_qfq_providers(transport) -> dict:
    from .qfq_baostock import BaoStockQfqProvider

    return {"sina": SinaQfqProvider(transport), "baostock": BaoStockQfqProvider(transport),
            "sohu": SohuQfqProvider(transport)}
