from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class Security:
    symbol: str  # sh.600519 / sz.000001 / bj.920002
    name: str
    listed_date: date | None = None
    delisted_date: date | None = None
    status: str = "listed"
    source: str = ""
    raw_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class Bar:
    date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None = None  # shares; precision retained in Batch.metadata
    amount: Decimal | None = None  # CNY
    is_trading: bool | None = None


@dataclass
class Batch:
    source: str
    symbol: str
    bars: list[Bar]
    raw_ids: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Industry:
    symbol: str
    as_of: date
    l1_code: str | None = None
    l1_name: str | None = None
    l2_code: str | None = None
    l2_name: str | None = None
    l3_code: str | None = None
    status: str = "unmapped"
    source: str = "swsresearch"
    raw_ids: tuple[str, ...] = ()
    detail: str = ""
    l3_name: str | None = None


@dataclass(frozen=True)
class Issue:
    symbol: str
    kind: str
    detail: dict[str, Any]
    date: date | None = None
    severity: str = "error"


@dataclass
class CheckResult:
    verified: list[Bar] = field(default_factory=list)
    issues: list[Issue] = field(default_factory=list)
    expected_dates: list[date] = field(default_factory=list)
    checked_dates: list[date] = field(default_factory=list)
    field_checks: dict[str, dict[str, Any]] = field(default_factory=dict)
