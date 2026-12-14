"""BaoStock's direct multiplicative QFQ prices at the displayed cent precision."""
from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from .models import Bar, Batch
from .providers import BaoStockProvider, ProviderError, _date, _decimal, _range, _symbol


CENT = Decimal("0.01")
PRICE_FIELDS = ("open", "high", "low", "close")


def parse_baostock_qfq(rows: list[dict[str, Any]], symbol: str, start: date, end: date,
                       raw_ids: list[str] | None = None) -> Batch:
    # Lazy import: qfq registers this provider through its optional-source
    # registry, while its shared metadata helper owns the window contract.
    from .qfq import _metadata

    _symbol(symbol)
    _range(start, end)
    if not symbol.startswith(("sh.", "sz.")):
        raise ProviderError("BaoStock qfq endpoint does not support Beijing securities")
    if not isinstance(rows, list):
        raise ProviderError("BaoStock qfq response must contain a row list")
    bars, dates, suspensions = [], [], []
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("code") != symbol:
            raise ProviderError("BaoStock qfq response security does not match the request")
        if row.get("adjustflag") != "2":
            raise ProviderError("BaoStock qfq response must explicitly declare adjustflag=2")
        day = _date(row.get("date"))
        if day in seen:
            raise ProviderError("BaoStock qfq response contains a duplicate date")
        seen.add(day)
        dates.append(day)
        status = row.get("tradestatus")
        if status not in ("0", "1"):
            raise ProviderError(f"Unknown BaoStock qfq trading status: {status!r}")
        if not start <= day <= end:
            continue
        if status == "0":
            evidence = {"date": str(day), "tradestatus": "0"}
            for field in ("volume", "amount"):
                value = row.get(field)
                number = None if value in (None, "") else _decimal(value, field)
                if number is not None and number != 0:
                    raise ProviderError("BaoStock qfq suspension contradicts its reported activity")
                evidence[field] = str(number) if number is not None else None
            suspensions.append(evidence)
            # This is source evidence, never a fabricated flat price bar. The
            # publisher separately requires the existing raw suspension proof.
            continue
        prices = [_decimal(row.get(field), field) for field in PRICE_FIELDS]
        opening, high, low, closing = prices
        if not low <= min(opening, closing) <= max(opening, closing) <= high:
            raise ProviderError("BaoStock qfq high-precision OHLC order is invalid")
        try:
            displayed = [price.quantize(CENT, rounding=ROUND_HALF_UP) for price in prices]
        except InvalidOperation as error:
            raise ProviderError("BaoStock qfq price cannot be represented at cent precision") from error
        bars.append(Bar(day, *displayed, is_trading=True))
    metadata = _metadata("baostock", dates, start, end, price_basis_check="each_row_adjustflag_2")
    metadata.update(requested_adjustflag="2", identity_check="each_row_code",
                    price_resolution="0.01", rounding="ROUND_HALF_UP", price_convention="multiplicative",
                    suspended_dates=[item["date"] for item in suspensions], source_suspensions=suspensions,
                    original_price_values="raw_response_archive")
    return Batch("baostock", symbol, bars, list(raw_ids or []), metadata)


class BaoStockQfqProvider(BaoStockProvider):
    """Reuse the SDK's archived, serialized login/query/pages/logout lifecycle."""

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        _symbol(symbol)
        _range(start, end)
        if not symbol.startswith(("sh.", "sz.")):
            raise ProviderError("BaoStock qfq endpoint does not support Beijing securities")
        params = {"symbol": symbol, "start": str(start), "end": str(end),
                  "frequency": "d", "adjustflag": "2", "fields": self.fields}
        rows = self._execute("qfq_daily", params, lambda bs: self._rows(bs.query_history_k_data_plus(
            symbol, self.fields, start_date=str(start), end_date=str(end), frequency="d", adjustflag="2")))
        return parse_baostock_qfq(rows, symbol, start, end, self.last_raw_ids)
