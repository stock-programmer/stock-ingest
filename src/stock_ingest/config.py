from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from .validation import validate_amount_tolerance_cny


DAILY_SOURCE_MARKETS = {
    "baostock": {"sh", "sz"}, "tencent": {"sh", "sz", "bj"},
    "sina": {"sh", "sz", "bj"}, "eastmoney": {"sh", "sz", "bj"},
    "sohu": {"sh", "sz"},
}

# Only adapters with established forward-adjustment evidence may vote.
QFQ_SOURCE_MARKETS = {source: DAILY_SOURCE_MARKETS[source] for source in ("baostock", "sina", "tencent", "eastmoney")}
QFQ_SOURCE_MARKETS["sohu"] = {"sh", "sz", "bj"}  # Official K-line dataDiv endpoint, separate from raw hisHq.


def default_qfq_sources() -> dict[str, list[str]]:
    return {market: ["tencent", "sohu"] for market in ("sh", "sz", "bj")}


def default_qfq_fallback_sources(primary=None) -> dict[str, list[str]]:
    primary = primary if primary is not None else default_qfq_sources()
    return {market: [source for source in ("tencent", "sohu", "baostock", "sina", "eastmoney")
                     if market in QFQ_SOURCE_MARKETS[source]
                     and source not in (primary.get(market) if isinstance(primary.get(market), list) else [])]
            for market in ("sh", "sz", "bj")}


@dataclass(frozen=True)
class Config:
    root: Path
    start_date: date
    database_dsn: str = field(repr=False)
    data_dir: Path
    post_request_delay_seconds: float = 1
    request_timeout_seconds: float = 20
    http_proxy_mode: str = "direct"
    source_publication_hour_shanghai: int = 20
    consecutive_failure_limit: int = 3
    daily_sources: dict[str, list[str]] = field(default_factory=lambda: {
        "sh": ["baostock", "tencent"], "sz": ["tencent", "sina"], "bj": ["tencent", "sina"]})
    source_attempts: int = 2
    daily_fallback_sources: dict[str, list[str]] = field(default_factory=lambda: {
        "sh": [], "sz": [], "bj": []})
    optional_markets: list[str] = field(default_factory=list)
    amount_tolerance_cny: Decimal = Decimal("0")
    qfq_enabled: bool = False
    qfq_sources: dict[str, list[str]] = field(default_factory=default_qfq_sources)
    qfq_fallback_sources: dict[str, list[str]] = field(default_factory=default_qfq_fallback_sources)

    @classmethod
    def load(cls, path: Path) -> "Config":
        path = path.resolve()
        data = json.loads(path.read_text(encoding="utf-8"))
        root = path.parent
        delay = float(data.get("post_request_delay_seconds", 1))
        if delay < 1:
            raise ValueError("post_request_delay_seconds must be at least 1")
        mode = data.get("http_proxy_mode", "direct")
        if mode not in {"direct", "system"}:
            raise ValueError("http_proxy_mode must be direct or system")
        hour = int(data.get("source_publication_hour_shanghai", 20))
        timeout = float(data.get("request_timeout_seconds", 20))
        failure_limit = int(data.get("consecutive_failure_limit", 3))
        attempts = int(data.get("source_attempts", 2))
        if not 0 <= hour <= 23 or timeout <= 0 or failure_limit < 1 or attempts < 1:
            raise ValueError("Invalid publication hour, timeout or failure limit")
        routing = data.get("daily_sources", {"sh": ["baostock", "tencent"],
                           "sz": ["tencent", "sina"], "bj": ["tencent", "sina"]})
        if set(routing) != {"sh", "sz", "bj"}:
            raise ValueError("daily_sources must configure sh, sz and bj")
        fallbacks = data.get("daily_fallback_sources", {"sh": [], "sz": [], "bj": []})
        if not isinstance(fallbacks, dict) or set(fallbacks) != {"sh", "sz", "bj"}:
            raise ValueError("daily_fallback_sources must configure sh, sz and bj")
        optional = data.get("optional_markets", [])
        qfq_enabled = data.get("qfq_enabled", False)
        if not isinstance(qfq_enabled, bool):
            raise ValueError("qfq_enabled must be a boolean")
        qfq_sources = data.get("qfq_sources", default_qfq_sources())
        if not isinstance(qfq_sources, dict) or set(qfq_sources) != {"sh", "sz", "bj"}:
            raise ValueError("qfq_sources must configure sh, sz and bj")
        qfq_fallbacks = data.get("qfq_fallback_sources", default_qfq_fallback_sources(qfq_sources))
        if not isinstance(qfq_fallbacks, dict) or set(qfq_fallbacks) != {"sh", "sz", "bj"}:
            raise ValueError("qfq_fallback_sources must configure sh, sz and bj")
        for market, pair in qfq_sources.items():
            if (not isinstance(pair, list) or len(pair) != 2
                    or not all(isinstance(source, str) for source in pair)
                    or len(set(pair)) != 2 or not set(pair) <= QFQ_SOURCE_MARKETS.keys()
                    or any(market not in QFQ_SOURCE_MARKETS[source] for source in pair)):
                raise ValueError(f"{market} requires two distinct supported qfq sources")
            extra = qfq_fallbacks[market]
            if (not isinstance(extra, list) or not all(isinstance(source, str) for source in extra)
                    or not set(extra) <= QFQ_SOURCE_MARKETS.keys()
                    or len(set(pair + extra)) != len(pair + extra)
                    or any(market not in QFQ_SOURCE_MARKETS[source] for source in extra)):
                raise ValueError(f"{market} requires distinct compatible qfq fallback sources")
        try:
            amount_tolerance = validate_amount_tolerance_cny(Decimal(str(data.get("amount_tolerance_cny", 0))))
        except (InvalidOperation, ValueError) as error:
            raise ValueError("amount_tolerance_cny must be a finite nonnegative amount in CNY") from error
        if (not isinstance(optional, list) or not all(isinstance(market, str) for market in optional)
                or len(set(optional)) != len(optional) or not set(optional) <= {"sh", "sz", "bj"}):
            raise ValueError("optional_markets must be a unique list of sh, sz or bj")
        for market, pair in routing.items():
            if (not isinstance(pair, list) or len(pair) != 2
                    or not all(isinstance(source, str) for source in pair)
                    or len(set(pair)) != 2 or not set(pair) <= DAILY_SOURCE_MARKETS.keys()):
                raise ValueError(f"{market} requires two distinct supported daily sources")
            extra = fallbacks[market]
            if (not isinstance(extra, list)
                    or not all(isinstance(source, str) for source in extra)
                    or not set(extra) <= DAILY_SOURCE_MARKETS.keys()
                    or len(set(pair + extra)) != len(pair + extra)):
                raise ValueError(f"{market} requires distinct additional daily sources")
            for source in pair + extra:
                if market not in DAILY_SOURCE_MARKETS[source]:
                    raise ValueError(f"{source} daily endpoint does not support {market}")
        dsn = os.environ.get("STOCK_DATABASE_DSN", data.get("database_dsn"))
        if not isinstance(dsn, str) or not dsn.strip():
            raise ValueError("Set STOCK_DATABASE_DSN to a PostgreSQL connection string")
        return cls(root, date.fromisoformat(data["start_date"]), dsn,
                   (root / data.get("data_dir", "data")).resolve(), delay,
                   timeout, mode, hour, failure_limit, routing, attempts, fallbacks, optional, amount_tolerance,
                   qfq_enabled, qfq_sources, qfq_fallbacks)

    def publication_cutoff(self, now: datetime | None = None) -> date:
        # Conservative scheduling choice, not a guarantee from a provider.
        local = (now or datetime.now(timezone.utc)).astimezone(timezone(timedelta(hours=8)))
        return local.date() if local.hour >= self.source_publication_hour_shanghai else local.date() - timedelta(days=1)
