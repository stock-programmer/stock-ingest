"""Unadjusted daily quote adapters with a shared, externally owned request gate.

Adapters start no background work. BaoStock can renew an expired session once;
all requests still use the shared gate. A response is only an observation;
the validation layer decides whether an observation is publishable.
"""
from __future__ import annotations

import base64
import contextlib
import importlib
import io
import json
import re
import socket
import threading
import time
import zlib
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Protocol

from .models import Bar, Batch, Security


class Transport(Protocol):
    timeout_seconds: float

    def get(self, url: str, params: dict | None = None,
            headers: dict | None = None) -> tuple[bytes, str]: ...

    def call(self, source: str, operation: str, params: dict,
             fn: Callable[[], Any]) -> tuple[Any, str]: ...


class ProviderError(ValueError):
    """A source response is unsuitable for normalization or incomplete."""


class _BaoStockSessionExpired(ProviderError):
    """The SDK explicitly rejected a request because its session expired."""


def _symbol(symbol: str) -> str:
    if not isinstance(symbol, str) or not re.fullmatch(r"(?:sh|sz|bj)\.\d{6}", symbol):
        raise ProviderError(f"Invalid canonical security identifier: {symbol!r}")
    return symbol.replace(".", "")


def _range(start: date, end: date) -> None:
    if start > end:
        raise ProviderError("start must be on or before end")


def _date(value: Any, field: str = "date") -> date:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ProviderError(f"Invalid {field}: {value!r}")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ProviderError(f"Invalid {field}: {value!r}") from exc


def _decimal(value: Any, field: str) -> Decimal:
    if value is None or isinstance(value, bool):
        raise ProviderError(f"Missing or invalid numeric {field}: {value!r}")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ProviderError(f"Invalid numeric {field}: {value!r}") from exc
    if not number.is_finite():
        raise ProviderError(f"Non-finite numeric {field}: {value!r}")
    return number


def _json(body: bytes) -> Any:
    for encoding in ("utf-8-sig", "gb18030"):
        try:
            return json.loads(body.decode(encoding), parse_float=Decimal)
        except UnicodeDecodeError:
            continue
        except json.JSONDecodeError as exc:
            raise ProviderError("Expected a JSON response, received invalid JSON") from exc
    raise ProviderError("Response encoding is neither UTF-8 nor GB18030")


def _window_metadata(dates: list[date], start: date, end: date,
                     request_count: int | None = None) -> dict[str, Any]:
    return {
        "requested_start": start.isoformat(), "requested_end": end.isoformat(),
        "returned_start": min(dates).isoformat() if dates else None,
        "returned_end": max(dates).isoformat() if dates else None,
        "returned_rows": len(dates),
        "out_of_range_rows": sum(not start <= day <= end for day in dates),
        "requested_count": request_count,
        # A newly listed stock can also have this shape. The validator uses the
        # listing date and exchange calendar; never infer suspension or success.
        "possible_window_truncation": bool(
            request_count and len(dates) >= request_count and dates and min(dates) > start
        ),
        "adjustment": "unadjusted", "currency": "CNY",
    }


def parse_tencent(payload: Any, symbol: str, start: date, end: date,
                  raw_ids: list[str] | None = None,
                  request_count: int | None = None) -> Batch:
    key = _symbol(symbol)
    _range(start, end)
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise ProviderError(f"Tencent unsuccessful response: {str(payload)[:160]}")
    record = payload.get("data", {}).get(key)
    if not isinstance(record, dict) or not isinstance(record.get("day"), list):
        raise ProviderError("Tencent response missing the requested symbol/unadjusted day array")
    qt = record.get("qt", {}).get(key)
    if qt is not None and (not isinstance(qt, list) or len(qt) < 3 or qt[2] != symbol[3:]):
        raise ProviderError("Tencent quote identity disagrees with the requested security")
    # This contract is board-specific, not inferred from the numeric values.
    # AKShare stock_hist_tx.py documents STAR volume in shares and ordinary
    # Shanghai/Shenzhen stock volume in hands. Do not copy its index-symbol
    # heuristic: sz.000001 is Ping An Bank in our stock-only universe.
    if symbol.startswith("sh.688"):
        volume_scale, volume_resolution, volume_unit = Decimal(1), "1", "share"
    elif symbol.startswith(("sh.60", "sz.00", "sz.30", "bj.")):
        volume_scale, volume_resolution, volume_unit = Decimal(100), "100", "hand_100_shares"
    else:
        # For example sh.689 CDRs are not covered by the cited sh688 contract.
        # Keep the response as evidence but withhold normalized volume until
        # its unit is established; never choose a multiplier to fit a peer.
        volume_scale, volume_resolution, volume_unit = None, None, "unknown"
    bars, dates = [], []
    for row in record["day"]:
        if not isinstance(row, list) or len(row) < 6:
            raise ProviderError("Tencent malformed daily row")
        day = _date(row[0])
        dates.append(day)
        if not start <= day <= end:
            continue
        # Tencent day: date, open, close, high, low, board-specific volume, ...,
        # amount (ten-thousand CNY). Optional amount is never estimated.
        bars.append(Bar(day, _decimal(row[1], "open"), _decimal(row[3], "high"),
                        _decimal(row[4], "low"), _decimal(row[2], "close"),
                        _decimal(row[5], "volume") * volume_scale if volume_scale is not None else None,
                        _decimal(row[8], "amount") * 10000 if len(row) > 8 else None,
                        None))
    metadata = _window_metadata(dates, start, end, request_count)
    metadata.update({"source_family": "tencent",
                     "identity_check": "response_symbol_key_and_quote_code",
                     "price_basis_check": "unadjusted_day_array",
                     "volume_resolution": volume_resolution, "amount_resolution": "100",
                     "source_volume_unit": volume_unit,
                     "source_amount_unit": "10000_CNY",
                     "source_basis": "https://github.com/akfamily/akshare/blob/main/akshare/stock_feature/stock_hist_tx.py"})
    return Batch("tencent", symbol, bars, raw_ids or [], metadata)


def parse_sina(payload: Any, symbol: str, start: date, end: date,
               raw_ids: list[str] | None = None,
               request_count: int | None = None) -> Batch:
    _symbol(symbol)
    _range(start, end)
    if not isinstance(payload, list):
        raise ProviderError("Sina response must be an array; null/error objects are not empty success")
    bars, dates = [], []
    for row in payload:
        if not isinstance(row, dict):
            raise ProviderError("Sina malformed daily row")
        day = _date(row.get("day"))
        dates.append(day)
        if not start <= day <= end:
            continue
        # This endpoint does not echo symbol or an adjustment flag. The exact
        # request is retained; cross-source checking remains mandatory.
        bars.append(Bar(day, *(_decimal(row.get(field), field)
                              for field in ("open", "high", "low", "close")),
                        _decimal(row.get("volume"), "volume"), None, None))
    metadata = _window_metadata(dates, start, end, request_count)
    metadata.update({"source_family": "sina",
                     "identity_check": "request_bound_no_response_symbol",
                     "price_basis_check": "endpoint_contract_no_response_flag",
                     "volume_resolution": "1", "amount_resolution": None,
                     "source_volume_unit": "share", "source_amount_unit": None,
                     "source_basis": "https://github.com/mpquant/Ashare/blob/main/Ashare.py"})
    return Batch("sina", symbol, bars, raw_ids or [], metadata)


def parse_baostock(rows: list[dict[str, Any]], symbol: str, start: date, end: date,
                   raw_ids: list[str] | None = None) -> Batch:
    _symbol(symbol)
    _range(start, end)
    bars, dates = [], []
    for row in rows:
        if not isinstance(row, dict) or row.get("code") != symbol:
            raise ProviderError("BaoStock response security does not match the request")
        if row.get("adjustflag") != "3":
            raise ProviderError("BaoStock response is not explicitly unadjusted (adjustflag=3)")
        day = _date(row.get("date"))
        dates.append(day)
        if not start <= day <= end:
            continue
        status = row.get("tradestatus")
        if status not in ("0", "1"):
            raise ProviderError(f"Unknown BaoStock trading status: {status!r}")
        # Explicit suspension is source evidence. Missing activity fields on
        # that row remain missing, rather than being fabricated as zero. A
        # trading row with missing volume/amount is still malformed.
        def activity(field: str) -> Decimal | None:
            value = row.get(field)
            if status == "0" and (value is None or value == ""):
                other_field = "amount" if field == "volume" else "volume"
                other_value = row.get(other_field)
                if other_value not in (None, "") and _decimal(other_value, other_field) > 0:
                    raise ProviderError("BaoStock suspended row has missing activity and positive counterevidence")
                return None
            return _decimal(value, field)

        bars.append(Bar(day, *(_decimal(row.get(field), field)
                              for field in ("open", "high", "low", "close")),
                        activity("volume"), activity("amount"), status == "1"))
    metadata = _window_metadata(dates, start, end)
    metadata.update({"source_family": "baostock",
                     "identity_check": "each_row_code", "price_basis_check": "each_row_adjustflag_3",
                     "volume_resolution": "1", "amount_resolution": "0.0001",
                     "source_volume_unit": "share", "source_amount_unit": "CNY",
                     "source_basis": "https://www.baostock.com/", "sdk_version": "0.9.4"})
    return Batch("baostock", symbol, bars, raw_ids or [], metadata)


def parse_eastmoney(payload: Any, symbol: str, start: date, end: date,
                    raw_ids: list[str] | None = None) -> Batch:
    _symbol(symbol)
    _range(start, end)
    if not isinstance(payload, dict) or str(payload.get("rc")) != "0":
        raise ProviderError("EastMoney unsuccessful daily response")
    record = payload.get("data")
    market = "1" if symbol.startswith("sh.") else "0"
    if (not isinstance(record, dict) or record.get("code") != symbol[3:]
            or str(record.get("market")) != market):
        raise ProviderError("EastMoney response security/market does not match the request")
    rows = record.get("klines")
    if not isinstance(rows, list):
        raise ProviderError("EastMoney response missing daily klines array")
    bars, dates = [], []
    for value in rows:
        if not isinstance(value, str):
            raise ProviderError("EastMoney malformed daily row")
        row = value.split(",")
        if len(row) < 7:
            raise ProviderError("EastMoney malformed daily row")
        day = _date(row[0])
        dates.append(day)
        if not start <= day <= end:
            continue
        # f51..f57: date, open, close, high, low, hands, CNY.
        bars.append(Bar(day, _decimal(row[1], "open"), _decimal(row[3], "high"),
                        _decimal(row[4], "low"), _decimal(row[2], "close"),
                        _decimal(row[5], "volume") * 100,
                        _decimal(row[6], "amount"), None))
    metadata = _window_metadata(dates, start, end)
    metadata.update({"source_family": "eastmoney",
                     "identity_check": "response_code_and_market",
                     "price_basis_check": "request_fqt_0_endpoint_contract",
                     "volume_resolution": "100", "amount_resolution": "0.01",
                     "source_volume_unit": "hand_100_shares", "source_amount_unit": "CNY",
                     "source_basis": "https://github.com/akfamily/akshare/blob/main/akshare/stock_feature/stock_hist_em.py"})
    return Batch("eastmoney", symbol, bars, raw_ids or [], metadata)


def parse_sohu(payload: Any, symbol: str, start: date, end: date,
               raw_ids: list[str] | None = None) -> Batch:
    _symbol(symbol)
    _range(start, end)
    if not symbol.startswith(("sh.", "sz.")):
        raise ProviderError("Sohu daily endpoint Beijing security contract is not established")
    if not isinstance(payload, list) or len(payload) != 1 or not isinstance(payload[0], dict):
        raise ProviderError("Sohu response must contain one requested security")
    record = payload[0]
    if str(record.get("status")) != "0":
        raise ProviderError("Sohu unsuccessful daily response")
    if record.get("code") != f"cn_{symbol[3:]}":
        raise ProviderError("Sohu response security does not match the request")
    rows = record.get("hq")
    if not isinstance(rows, list):
        raise ProviderError("Sohu response missing daily hq array")
    bars, dates = [], []
    for row in rows:
        if not isinstance(row, list) or len(row) < 9:
            raise ProviderError("Sohu malformed daily row")
        day = _date(row[0])
        dates.append(day)
        if not start <= day <= end:
            continue
        # The official historical table publishes hands and ten-thousand CNY,
        # separately from its optional after-hours volume column.
        bars.append(Bar(day, _decimal(row[1], "open"), _decimal(row[6], "high"),
                        _decimal(row[5], "low"), _decimal(row[2], "close"),
                        _decimal(row[7], "volume") * 100,
                        _decimal(row[8], "amount") * 10000, None))
    metadata = _window_metadata(dates, start, end)
    metadata.update({"source_family": "sohu", "identity_check": "response_cn_code",
                     "price_basis_check": "historical_table_unadjusted_endpoint_contract",
                     "volume_resolution": "100", "amount_resolution": "100",
                     "source_volume_unit": "hand_100_shares", "source_amount_unit": "10000_CNY",
                     "source_basis": f"https://q.stock.sohu.com/cn/{symbol[3:]}/lshq.shtml"})
    return Batch("sohu", symbol, bars, raw_ids or [], metadata)


def _recent_count(start: date, end: date, maximum: int) -> int:
    _range(start, end)
    # Both public endpoints can ignore the date bounds. Cover calendar days to
    # today, then filter locally. Refuse a window we cannot safely request.
    count = (max(date.today(), end) - start).days + 1
    if count > maximum:
        raise ProviderError(f"Requested window needs {count} daily slots; endpoint maximum is {maximum}. "
                            "Use another historical source; truncation is not permitted.")
    return max(count, 1)


class TencentProvider:
    source = "tencent"
    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    max_rows = 640

    def __init__(self, transport: Transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        key = _symbol(symbol)
        count = _recent_count(start, end, self.max_rows)
        params = {"param": f"{key},day,{start.isoformat()},{end.isoformat()},{count},"}
        body, raw_id = self.transport.get(self.url, params=params,
                                         headers={"Referer": "https://gu.qq.com/"})
        return parse_tencent(_json(body), symbol, start, end, [raw_id], count)

    def close(self) -> None:
        pass


class SinaProvider:
    source = "sina"
    url = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
    max_rows = 1023

    def __init__(self, transport: Transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        key = _symbol(symbol)
        count = _recent_count(start, end, self.max_rows)
        body, raw_id = self.transport.get(
            self.url, params={"symbol": key, "scale": 240, "ma": 5, "datalen": count},
            headers={"Referer": "https://finance.sina.com.cn/"})
        return parse_sina(_json(body), symbol, start, end, [raw_id], count)

    def close(self) -> None:
        pass


class EastMoneyProvider:
    source = "eastmoney"
    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"

    def __init__(self, transport: Transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        _symbol(symbol)
        _range(start, end)
        market = 1 if symbol.startswith("sh.") else 0
        params = {"fields1": "f1,f2,f3,f4,f5,f6",
                  "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
                  "ut": "7eea3edcaed734bea9cbfc24409ed989", "klt": "101", "fqt": "0",
                  "secid": f"{market}.{symbol[3:]}",
                  "beg": start.strftime("%Y%m%d"), "end": end.strftime("%Y%m%d")}
        body, raw_id = self.transport.get(self.url, params=params,
                                         headers={"Referer": "https://quote.eastmoney.com/"})
        return parse_eastmoney(_json(body), symbol, start, end, [raw_id])

    def close(self) -> None:
        pass


class SohuProvider:
    source = "sohu"
    url = "https://q.stock.sohu.com/hisHq"
    # Stay strictly below the official 100-row response cap. Hitting that cap
    # is then an observable contract violation, never presumed complete.
    max_rows = 100
    max_window_days = max_rows - 1

    def __init__(self, transport: Transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        _symbol(symbol)
        _range(start, end)
        if not symbol.startswith(("sh.", "sz.")):
            raise ProviderError("Sohu daily endpoint Beijing security contract is not established")
        batches, windows, cursor = [], [], start
        while cursor <= end:
            window_end = min(cursor + timedelta(days=self.max_window_days - 1), end)
            params = {"code": f"cn_{symbol[3:]}", "start": cursor.strftime("%Y%m%d"),
                      "end": window_end.strftime("%Y%m%d"), "stat": "0",
                      "order": "A", "period": "d"}
            body, raw_id = self.transport.get(
                self.url, params=params,
                headers={"Referer": f"https://q.stock.sohu.com/cn/{symbol[3:]}/lshq.shtml"})
            batch = parse_sohu(_json(body), symbol, cursor, window_end, [raw_id])
            if batch.metadata["returned_rows"] >= self.max_rows:
                raise ProviderError("Sohu response reaches the 100-row limit; possible window truncation")
            batches.append(batch)
            windows.append(dict(batch.metadata))
            if window_end == end:
                break
            cursor = window_end + timedelta(days=1)
        bars = [bar for batch in batches for bar in batch.bars]
        metadata = dict(batches[0].metadata)
        metadata.update(_window_metadata([bar.date for bar in bars], start, end))
        metadata["request_windows"] = windows
        metadata["out_of_range_rows"] = sum(batch.metadata["out_of_range_rows"] for batch in batches)
        return Batch(self.source, symbol, bars, [raw_id for batch in batches for raw_id in batch.raw_ids], metadata)

    def close(self) -> None:
        pass


_SDK_LOCK = threading.Lock()
_WIRE_END = b"<![CDATA[]]>\n"


def _read_baostock_wire(sock: Any, message: str, timeout: float,
                        header_length: int, compressed_types: tuple[str, ...]) -> dict[str, str]:
    """Bounded version of the SDK exchange: EOF cannot spin forever.

    The raw wire bytes (including compression) and decoded SDK message are both
    returned for archival. Socket timeout is also an overall response deadline.
    """
    received = bytearray()
    try:
        deadline = time.monotonic() + timeout
        sock.settimeout(timeout)
        sock.sendall((message + "\n").encode("utf-8"))
        while not received.endswith(_WIRE_END):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("BaoStock response deadline expired")
            sock.settimeout(remaining)
            block = sock.recv(8192)
            if not block:
                raise ConnectionError("BaoStock closed the connection before a complete response")
            received.extend(block)
            if len(received) > 64 * 1024 * 1024:
                raise ProviderError("BaoStock response exceeds the protocol safety limit (64 MiB)")
        wire = bytes(received)
        header = wire[:header_length].decode("utf-8")
        header_parts = header.split("\x01")
        if len(header_parts) < 3:
            raise ProviderError("Malformed BaoStock protocol header")
        if header_parts[1] in compressed_types:
            try:
                length = int(header_parts[2])
                compressed = wire[header_length:header_length + length]
                if len(compressed) != length:
                    raise ProviderError("Truncated BaoStock compressed body")
                body = zlib.decompress(compressed).decode("utf-8")
            except (ValueError, zlib.error, UnicodeDecodeError) as exc:
                raise ProviderError("Invalid BaoStock compressed body") from exc
            decoded = header + body
        else:
            decoded = wire.decode("utf-8")
        return {"wire_base64": base64.b64encode(wire).decode("ascii"), "decoded": decoded}
    except Exception as exc:
        # The transport archives this even when EOF or decoding prevents a
        # normal result. Only received bytes are attached, never the request
        # message (which could contain login credentials).
        exc.raw_body = bytes(received)
        raise


class BaoStockProvider:
    source = "baostock"
    fields = "date,code,open,high,low,close,volume,amount,adjustflag,tradestatus"

    def __init__(self, transport: Transport, timeout_seconds: float | None = None):
        self.transport = transport
        self.timeout = timeout_seconds or getattr(transport, "timeout_seconds", 20)
        self._socket: Any = None
        self._logged_in = False
        self._active_raw_ids: list[str] = []
        self.last_raw_ids: list[str] = []

    def _disconnect(self) -> None:
        if self._socket is not None:
            self._socket.close()
        self._socket = None
        self._logged_in = False

    def _execute(self, operation: str, params: dict, fn: Callable[[Any], Any]) -> Any:
        try:
            bs = importlib.import_module("baostock")
            sdk_socket = importlib.import_module("baostock.util.socketutil")
            sdk_context = importlib.import_module("baostock.common.context")
            constants = importlib.import_module("baostock.common.contants")
        except ImportError as exc:
            raise ProviderError("BaoStock dependency is missing; install the project's dependencies") from exc
        with _SDK_LOCK:
            previous_send = sdk_socket.send_msg
            previous_connect = sdk_socket.SocketUtil.connect
            previous_socket = getattr(sdk_context, "default_socket", None)
            self._active_raw_ids = []

            def connect(_sdk_self: Any, _api_key: str) -> None:
                # Actual connection belongs inside the send operation's gate.
                setattr(sdk_context, "default_socket", self._socket)

            def send(message: str) -> str:
                request_body = message[constants.MESSAGE_HEADER_LENGTH:].split("\x01")
                method = request_body[0]
                safe_params = dict(params) if method not in ("login", "logout") else {}
                if len(request_body) > 3 and request_body[2].isdigit() and method.startswith("query_"):
                    safe_params["page"] = request_body[2]

                def exchange() -> dict[str, str]:
                    if self._socket is None:
                        self._socket = socket.create_connection(
                            (constants.BAOSTOCK_SERVER_IP, constants.BAOSTOCK_SERVER_PORT), timeout=self.timeout)
                    setattr(sdk_context, "default_socket", self._socket)
                    return _read_baostock_wire(self._socket, message, self.timeout,
                                               constants.MESSAGE_HEADER_LENGTH,
                                               constants.COMPRESSED_MESSAGE_TYPE_TUPLE)

                try:
                    result, raw_id = self.transport.call(self.source, method, safe_params, exchange)
                except BaseException:
                    self._disconnect()
                    raise
                self._active_raw_ids.append(raw_id)
                return result["decoded"]

            sdk_socket.send_msg = send
            sdk_socket.SocketUtil.connect = connect
            setattr(sdk_context, "default_socket", self._socket)
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    for session_attempt in range(2):
                        if not self._logged_in and operation != "logout":
                            # A failed login is not an expired query session;
                            # do not retry credentials or other login failures.
                            self._check(bs.login())
                            self._logged_in = True
                        try:
                            result = fn(bs)
                            break
                        except _BaoStockSessionExpired:
                            if operation == "logout" or session_attempt:
                                raise
                            # Discard the old socket and any partial result.
                            # Repeat the complete operation after one login;
                            # retain every raw response in this operation's
                            # archive list and pace each send through Transport.
                            self._disconnect()
                self.last_raw_ids = list(self._active_raw_ids)
                return result
            except BaseException:
                self.last_raw_ids = list(self._active_raw_ids)
                self._disconnect()
                raise
            finally:
                sdk_socket.send_msg = previous_send
                sdk_socket.SocketUtil.connect = previous_connect
                setattr(sdk_context, "default_socket", previous_socket)

    @staticmethod
    def _check(result: Any) -> None:
        if result is None or str(getattr(result, "error_code", None)) != "0":
            error = (_BaoStockSessionExpired if str(getattr(result, "error_code", None)) == "10001001"
                     else ProviderError)
            raise error(f"BaoStock error {getattr(result, 'error_code', 'none')}: "
                        f"{getattr(result, 'error_msg', 'missing result')}")

    @classmethod
    def _rows(cls, result: Any) -> list[dict[str, Any]]:
        cls._check(result)
        fields = list(result.fields)
        if not fields or len(fields) != len(set(fields)):
            raise ProviderError("BaoStock field list is empty or duplicated")
        rows = []
        while result.next():
            cls._check(result)
            values = result.get_row_data()
            if len(values) != len(fields):
                raise ProviderError("BaoStock row width disagrees with field list")
            rows.append(dict(zip(fields, values)))
        # next() can encounter a failed page and return False. Do not certify the
        # partial rows accumulated before that failure.
        cls._check(result)
        return rows

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        _symbol(symbol)
        _range(start, end)
        if not symbol.startswith(("sh.", "sz.")):
            raise ProviderError("BaoStock daily endpoint does not support Beijing securities")
        params = {"symbol": symbol, "start": start.isoformat(), "end": end.isoformat(),
                  "frequency": "d", "adjustflag": "3", "fields": self.fields}
        rows = self._execute("daily", params, lambda bs: self._rows(bs.query_history_k_data_plus(
            symbol, self.fields, start_date=start.isoformat(), end_date=end.isoformat(),
            frequency="d", adjustflag="3")))
        return parse_baostock(rows, symbol, start, end, self.last_raw_ids)

    def trading_dates(self, start: date, end: date) -> list[date]:
        _range(start, end)
        rows = self._execute("calendar", {"start": str(start), "end": str(end)},
                             lambda bs: self._rows(bs.query_trade_dates(str(start), str(end))))
        seen, trading = set(), []
        for row in rows:
            day = _date(row.get("calendar_date"), "calendar_date")
            if not start <= day <= end or day in seen:
                raise ProviderError("BaoStock calendar contains duplicate or out-of-range dates")
            seen.add(day)
            status = row.get("is_trading_day")
            if status not in ("0", "1"):
                raise ProviderError("BaoStock calendar has an unknown trading-day status")
            if status == "1":
                trading.append(day)
        if len(seen) != (end - start).days + 1:
            raise ProviderError("BaoStock calendar is incomplete")
        return sorted(trading)

    def securities(self) -> list[Security]:
        rows = self._execute("securities", {}, lambda bs: self._rows(bs.query_stock_basic()))
        result, seen = [], set()
        for row in rows:
            symbol = row.get("code", "")
            if row.get("type") != "1" or row.get("status") != "1":
                continue
            # SDK type=1 also includes B shares. Select current mainland A shares.
            if not re.fullmatch(r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})", symbol):
                continue
            if symbol in seen or not row.get("code_name", "").strip():
                raise ProviderError("BaoStock stock master has a duplicate code or missing name")
            seen.add(symbol)
            result.append(Security(symbol, row["code_name"].strip(),
                                   _date(row["ipoDate"]) if row.get("ipoDate") else None,
                                   _date(row["outDate"]) if row.get("outDate") else None,
                                   "listed", "baostock", tuple(self.last_raw_ids)))
        if not result:
            raise ProviderError("BaoStock returned no current Shanghai/Shenzhen A shares")
        return result

    def close(self) -> None:
        try:
            if self._logged_in:
                self._execute("logout", {}, lambda bs: self._check(bs.logout()))
        finally:
            self._disconnect()
