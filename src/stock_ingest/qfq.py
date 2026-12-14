"""Direct supplier forward-adjusted prices, published as whole-stock snapshots.

The unadjusted adapters and tables retain their original contract.  This module
keeps provider adjustment evidence. A new snapshot applies the QFQ-specific
price arbitration policy to every trading session, preserving one source's
whole-window series and durable raw suspension evidence.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
import hashlib
from pathlib import Path
from typing import Any
from uuid import uuid4
import sys

from psycopg.types.json import Jsonb

from .models import Bar, Batch, Security
from .providers import (ProviderError, Transport, _date, _decimal, _json, _range,
                        _symbol, _window_metadata)
from .runtime import _durable_write, qfq_report_summary
from .storage import _plain
from .transport import SourceError
from .validation import ohlc_majority


PRICE_FIELDS = ("open", "high", "low", "close")
QFQ_SOURCES = {"tencent", "eastmoney", "sina", "baostock", "sohu"}
QFQ_RULE_VERSION = "qfq_arbitration_v4_tencent_unresolved"


def _metadata(source, dates, start, end, *, price_basis_check, request_count=None):
    metadata = _window_metadata(dates, start, end, request_count)
    metadata.update(adjustment="qfq", source_family=source,
                    price_basis_check=price_basis_check,
                    adjustment_anchor="provider_latest_at_fetch",
                    price_only=True)
    return metadata


def parse_tencent_qfq(payload: Any, symbol: str, start: date, end: date,
                      raw_ids: list[str] | None = None,
                      request_count: int = 640, *, requested_adjust: str) -> Batch:
    key = _symbol(symbol)
    _range(start, end)
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise ProviderError("Tencent unsuccessful qfq response")
    data = payload.get("data")
    record = data.get(key) if isinstance(data, dict) else None
    if requested_adjust != "qfq":
        raise ProviderError("Tencent qfq parser requires an explicit qfq request")
    if not isinstance(record, dict):
        raise ProviderError("Tencent response missing requested symbol")
    # Securities without adjustments can return day for an explicit qfq
    # request. Preserve that distinction for QFQ arbitration with valid peer
    # observations; ordinary raw adapters cannot enter this path.
    series = "qfqday" if isinstance(record.get("qfqday"), list) else "day"
    if not isinstance(record.get(series), list) or (series == "day" and "hfqday" in record):
        raise ProviderError("Tencent response lacks a compatible qfq price series")
    qt = record.get("qt", {}).get(key)
    if qt is not None and (not isinstance(qt, list) or len(qt) < 3 or qt[2] != symbol[3:]):
        raise ProviderError("Tencent qfq quote identity disagrees with requested security")
    bars, dates = [], []
    for row in record[series]:
        if not isinstance(row, list) or len(row) < 5:
            raise ProviderError("Tencent malformed qfq row")
        day = _date(row[0])
        dates.append(day)
        if start <= day <= end:
            bars.append(Bar(day, _decimal(row[1], "open"), _decimal(row[3], "high"),
                            _decimal(row[4], "low"), _decimal(row[2], "close")))
    metadata = _metadata("tencent", dates, start, end,
                         price_basis_check=("qfqday_array" if series == "qfqday" else
                                            "explicit_qfq_request_day_response"), request_count=request_count)
    metadata.update(requested_adjust=requested_adjust, response_series=series)
    return Batch("tencent", symbol, bars, raw_ids or [], metadata)


def parse_eastmoney_qfq(payload: Any, symbol: str, start: date, end: date,
                        raw_ids: list[str] | None = None, *, requested_fqt: str) -> Batch:
    _symbol(symbol)
    _range(start, end)
    if requested_fqt != "1":
        raise ProviderError("EastMoney qfq parser requires an explicit fqt=1 request")
    if not isinstance(payload, dict) or str(payload.get("rc")) != "0":
        raise ProviderError("EastMoney unsuccessful qfq response")
    record = payload.get("data")
    market = "1" if symbol.startswith("sh.") else "0"
    if (not isinstance(record, dict) or record.get("code") != symbol[3:]
            or str(record.get("market")) != market):
        raise ProviderError("EastMoney qfq response security/market mismatch")
    # The live endpoint does not normally echo fqt.  If present, it must agree.
    if any("fqt" in obj and str(obj["fqt"]) != "1" for obj in (payload, record)):
        raise ProviderError("EastMoney response contradicts requested fqt=1")
    rows = record.get("klines")
    if not isinstance(rows, list):
        raise ProviderError("EastMoney qfq response missing klines array")
    bars, dates = [], []
    for value in rows:
        row = value.split(",") if isinstance(value, str) else []
        if len(row) < 5:
            raise ProviderError("EastMoney malformed qfq row")
        day = _date(row[0])
        dates.append(day)
        if start <= day <= end:
            bars.append(Bar(day, _decimal(row[1], "open"), _decimal(row[3], "high"),
                            _decimal(row[4], "low"), _decimal(row[2], "close")))
    metadata = _metadata("eastmoney", dates, start, end, price_basis_check="request_fqt_1")
    metadata["requested_fqt"] = requested_fqt
    return Batch("eastmoney", symbol, bars, raw_ids or [], metadata)


class TencentQfqProvider:
    source = "tencent"
    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    max_rows = 640
    chunk_days = 600  # Calendar days: below the endpoint's 640-row bound.

    def __init__(self, transport: Transport):
        self.transport = transport

    def fetch(self, symbol: str, start: date, end: date) -> Batch:
        key = _symbol(symbol)
        _range(start, end)
        cursor, chunks, bars, raw_ids = start, [], [], []
        while cursor <= end:
            chunk_end = min(end, cursor + timedelta(days=self.chunk_days - 1))
            params = {"param": f"{key},day,{cursor.isoformat()},{chunk_end.isoformat()},{self.max_rows},qfq"}
            body, raw_id = self.transport.get(self.url, params=params,
                                             headers={"Referer": "https://gu.qq.com/"})
            batch = parse_tencent_qfq(_json(body), symbol, cursor, chunk_end, [raw_id], self.max_rows,
                                      requested_adjust="qfq")
            chunks.append(batch.metadata)
            bars.extend(batch.bars)
            raw_ids.extend(batch.raw_ids)
            if chunk_end == end:
                break
            cursor = chunk_end + timedelta(days=1)
        metadata = _metadata("tencent", [bar.date for bar in bars], start, end,
                             price_basis_check="qfqday_array")
        metadata["chunks"] = chunks
        series = {chunk["response_series"] for chunk in chunks}
        metadata.update(requested_adjust="qfq", response_series=next(iter(series)) if len(series) == 1 else "mixed")
        if "day" in series:
            metadata["price_basis_check"] = "explicit_qfq_request_day_response"
        metadata["possible_window_truncation"] = any(c["possible_window_truncation"] for c in chunks)
        return Batch(self.source, symbol, bars, raw_ids, metadata)

    def close(self):
        pass


class EastMoneyQfqProvider:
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
                  "ut": "7eea3edcaed734bea9cbfc24409ed989", "klt": "101", "fqt": "1",
                  "secid": f"{market}.{symbol[3:]}",
                  "beg": start.strftime("%Y%m%d"), "end": end.strftime("%Y%m%d")}
        body, raw_id = self.transport.get(self.url, params=params,
                                         headers={"Referer": "https://quote.eastmoney.com/"})
        return parse_eastmoney_qfq(_json(body), symbol, start, end, [raw_id], requested_fqt=params["fqt"])

    def close(self):
        pass


_DDL = """
CREATE TABLE IF NOT EXISTS qfq_checkpoint (
    symbol TEXT PRIMARY KEY REFERENCES security(symbol),
    start_date DATE NOT NULL, end_date DATE NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('VERIFIED', 'PENDING')),
    run_id UUID NOT NULL REFERENCES ingestion_run(id),
    expected_dates JSONB NOT NULL, checked_dates JSONB NOT NULL,
    report JSONB NOT NULL, report_summary JSONB,
    snapshot_id UUID, published_start DATE, published_end DATE,
    published_run UUID REFERENCES ingestion_run(id),
    verified_rows INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ,
    CHECK (start_date <= end_date),
    CHECK (published_start IS NULL OR published_start <= published_end)
);
ALTER TABLE qfq_checkpoint ADD COLUMN IF NOT EXISTS report_summary JSONB;
CREATE TABLE IF NOT EXISTS daily_bar_qfq (
    symbol TEXT NOT NULL REFERENCES security(symbol), trade_date DATE NOT NULL,
    price_basis TEXT NOT NULL DEFAULT 'qfq' CHECK (price_basis = 'qfq'),
    open NUMERIC NOT NULL, high NUMERIC NOT NULL, low NUMERIC NOT NULL, close NUMERIC NOT NULL,
    snapshot_id UUID NOT NULL,
    verified_run UUID NOT NULL REFERENCES ingestion_run(id),
    quality JSONB NOT NULL, verified_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    CHECK (low <= LEAST(open, close) AND GREATEST(open, close) <= high),
    CHECK (open NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
       AND high NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
       AND low NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
       AND close NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric))
);
CREATE OR REPLACE VIEW daily_bar_qfq_current AS
    SELECT b.*, c.published_start AS snapshot_start, c.published_end AS snapshot_end,
           c.published_at AS snapshot_at
    FROM daily_bar_qfq b JOIN qfq_checkpoint c ON c.symbol = b.symbol
    WHERE c.status = 'VERIFIED' AND c.snapshot_id = b.snapshot_id
      AND c.start_date = c.published_start AND c.end_date = c.published_end
      AND c.expected_dates = c.checked_dates
      AND b.trade_date BETWEEN c.published_start AND c.published_end;
"""


_SCHEMA_TAG = "stock_ingest:qfq_schema_v2_summary:"
_SCHEMA_STATE = """
    SELECT to_regclass('qfq_checkpoint') IS NOT NULL AS checkpoint_exists,
           to_regclass('daily_bar_qfq') IS NOT NULL AS bars_exist,
           EXISTS (SELECT 1 FROM pg_attribute
                   WHERE attrelid = to_regclass('qfq_checkpoint')
                     AND attname = 'report_summary' AND atttypid = 'jsonb'::regtype
                     AND NOT attisdropped) AS summary_exists,
           obj_description(to_regclass('daily_bar_qfq_current'), 'pg_class') AS schema_tag,
           pg_get_viewdef(to_regclass('daily_bar_qfq_current'), true) AS view_definition
"""


def _schema_tag(definition):
    return _SCHEMA_TAG + hashlib.sha256(definition.encode("utf-8")).hexdigest()


def init_qfq_schema(db) -> None:
    """Migrate once; later collectors only inspect the catalog, without DDL locks."""
    with db._connection() as conn:
        state = conn.execute(_SCHEMA_STATE).fetchone()
        if (state["checkpoint_exists"] and state["bars_exist"] and state["summary_exists"]
                and state["view_definition"]
                and state["schema_tag"] == _schema_tag(state["view_definition"])):
            return
        conn.execute("SET LOCAL lock_timeout = '5s'")
        conn.execute(_DDL)
        definition = conn.execute("SELECT pg_get_viewdef('daily_bar_qfq_current'::regclass, true) AS definition").fetchone()
        # The version marker also fingerprints the installed view, so an
        # externally replaced definition cannot silently pass the fast path.
        conn.execute("COMMENT ON VIEW daily_bar_qfq_current IS '" + _schema_tag(definition["definition"]) + "'")


def _expected(security, calendar, floor, end):
    _range(floor, end)
    return sorted({day for day in calendar if floor <= day <= end
                   and (security.listed_date is None or day >= security.listed_date)
                   and (security.delisted_date is None or day < security.delisted_date)})


def _valid_price(bar):
    return (all(isinstance(getattr(bar, field), Decimal) and getattr(bar, field).is_finite()
                for field in PRICE_FIELDS)
            and bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high)


def _price_decision(values, families, *, allow_degraded):
    """Keep raw-price majority rules unchanged; adjudicate QFQ disagreements only."""
    winner = ohlc_majority(values, families)
    if winner is not None:
        return winner, {"arbitration_level": "strict_majority"}
    if not allow_degraded or len({families[source] for source in values}) < 2:
        return None, {}

    groups = []
    for candidate in dict.fromkeys(values.values()):
        supporting = {family for family in {families[source] for source in values}
                      if all(value == candidate for source, value in values.items()
                             if families[source] == family)}
        support = [source for source in values if families[source] in supporting]
        groups.append((candidate, support, supporting))
    pairs = [group for group in groups if len(group[2]) >= 2]
    if pairs:
        # Groups and their members retain the configured source order. Tencent
        # breaks a tie between qualifying pairs, never overrides a majority.
        winner = next((group for group in pairs if "tencent" in group[1]), pairs[0])
        level = "independent_pair"
        reason = ("only_agreeing_pair" if len(pairs) == 1 else
                  "tencent_pair_priority" if "tencent" in winner[1] else "configured_source_order")
    elif "tencent" in values and len(set(values.values())) == len(values):
        winner = (values["tencent"], ["tencent"], {families["tencent"]})
        level, reason = "tencent_fallback", "all_valid_sources_disagree"
    else:
        return None, {}
    return winner, {
        "arbitration_level": level, "arbitration_reason": reason,
        "source_values": {source: list(map(str, value)) for source, value in values.items()},
        "candidate_groups": [{"values": list(map(str, value)), "sources": support,
                              "source_families": sorted(supporting)}
                             for value, support, supporting in groups],
    }


def _source_contract_valid(batch, symbol, floor, end):
    valid_basis = ((batch.metadata.get("price_basis_check") in
                    {"qfqday_array", "explicit_qfq_request_day_response"}
                    and batch.metadata.get("requested_adjust") == "qfq") if batch.source == "tencent" else
                   (batch.metadata.get("price_basis_check") == "request_fqt_1"
                    and batch.metadata.get("requested_fqt") == "1") if batch.source == "eastmoney" else
                   (batch.metadata.get("price_basis_check") == "each_row_adjustflag_2"
                    and batch.metadata.get("requested_adjustflag") == "2") if batch.source == "baostock" else
                   (batch.metadata.get("price_basis_check") == "sina_qfq_factor"
                    and batch.metadata.get("factor_raw_ids")) if batch.source == "sina" else
                   (batch.metadata.get("price_basis_check") == "sohu_qfq_contract"
                    and batch.metadata.get("requested_adjust") == "qfq") if batch.source == "sohu" else False)
    return bool(batch.source in QFQ_SOURCES and batch.symbol == symbol
                and batch.metadata.get("source_family") == batch.source
                and batch.metadata.get("adjustment") == "qfq" and valid_basis and batch.raw_ids
                and batch.metadata.get("requested_start") == str(floor)
                and batch.metadata.get("requested_end") == str(end)
                and not batch.metadata.get("possible_window_truncation"))


def _validate(security, batches, expected, floor, end, suspended, field_checks=None, *, allow_degraded=True):
    """Return prices/checks/issues; an empty or absent response is never suspension."""
    issues, checked, verified, indexed = [], [], [], {}

    field_checks = field_checks if field_checks is not None else {}
    def issue(kind, detail, day=None, severity="error"):
        issues.append({"kind": kind, "detail": detail, "date": str(day) if day else None,
                       "severity": severity})

    if not expected and not batches:
        return verified, checked, issues
    counts = Counter(batch.source for batch in batches)
    eligible = {}
    for batch in batches:
        if counts[batch.source] != 1 or not _source_contract_valid(batch, security.symbol, floor, end):
            issue("invalid_source_contract", {"source": batch.source}, severity="warning")
            continue
        rows = {}
        duplicates = {day for day, count in Counter(bar.date for bar in batch.bars).items() if count > 1}
        for bar in batch.bars:
            if bar.date in duplicates or bar.date not in expected or not _valid_price(bar):
                issue("invalid_source_row", {"source": batch.source, "duplicate": bar.date in duplicates}, bar.date,
                      "warning")
            else:
                rows[bar.date] = bar
        indexed[batch.source] = rows
        eligible[batch.source] = batch
    families = {source: batch.metadata["source_family"] for source, batch in eligible.items()}
    if len(set(families.values())) < 2:
        issue("insufficient_sources", {"required_independent_families": 2, "received": list(eligible)})
    for day in expected:
        rows = {source: values[day] for source, values in indexed.items() if day in values}
        proof = {"rule_version": QFQ_RULE_VERSION, "price_basis": "qfq", "valid_sources": list(rows),
                 "source_families": families, "supporting_sources": [], "witness_sources": []}
        field_checks[str(day)] = proof
        if day in suspended:
            if rows:
                issue("suspension_conflict", {"sources_with_prices": list(rows)}, day)
            elif len(set(families.values())) >= 2:
                checked.append(day)
                proof.update(status="confirmed_suspension", witness_sources=list(eligible)[:2])
            else:
                issue("missing_source_for_suspension", {}, day)
        else:
            values = {source: tuple(getattr(bar, field) for field in PRICE_FIELDS) for source, bar in rows.items()}
            winner, decision = _price_decision(values, families, allow_degraded=allow_degraded)
            if winner is None:
                issue("missing_session" if len({families[source] for source in rows}) < 2 else "price_conflict",
                      {"sources": list(rows), "values": {source: list(map(str, value)) for source, value in values.items()}}, day)
                continue
            _, support, supporting_families = winner
            witnesses = list(dict.fromkeys(families[source] for source in support))
            witness_sources = [next(source for source in support if families[source] == family) for family in witnesses[:2]]
            selected = next(source for source in eligible if source in support)
            dissenters = sorted(set(rows) - set(support))
            degraded = decision["arbitration_level"] != "strict_majority"
            proof.update(status="accepted_with_warning" if degraded else "verified",
                         supporting_sources=support, witness_sources=witness_sources,
                         dissenting_sources=dissenters, selected_source=selected,
                         supporting_family_count=len(supporting_families),
                         cross_verified=decision["arbitration_level"] != "tencent_fallback", **decision)
            if degraded:
                issue("price_conflict_adjudicated", {**decision, "selected_values": list(map(str, winner[0])),
                      "supporting_sources": support, "dissenting_sources": dissenters}, day, "warning")
            elif dissenters:
                issue("price_dissent_resolved", {"supporting_sources": support, "dissenting_sources": dissenters}, day, "warning")
            checked.append(day)
            verified.append(rows[selected])
    # Publish one provider's complete series. Daily majorities may establish
    # evidence, but cannot splice incompatible adjustment algorithms together.
    if verified and checked == expected:
        anchors = [source for source in eligible if all(source in field_checks[str(bar.date)]["supporting_sources"]
                                                       for bar in verified)]
        if not anchors:
            issue("inconsistent_snapshot_basis", {
                "reason": "no single source supports every daily arbitration result",
                "source_unsupported_dates": {
                    source: [str(bar.date) for bar in verified
                             if source not in field_checks[str(bar.date)]["supporting_sources"]]
                    for source in eligible},
            })
        else:
            selected = anchors[0]
            verified = [indexed[selected][bar.date] for bar in verified]
            for bar in verified:
                field_checks[str(bar.date)]["selected_source"] = selected

    # A user-authorized fallback applies only after normal validation fails.
    # Keep one complete Tencent series, never stitch its prices into another
    # provider's adjustment basis. Strict source probing must still seek peers.
    unresolved = [item for item in issues if item["severity"] == "error"]
    fallback_kinds = {"insufficient_sources", "missing_session", "missing_source_for_suspension",
                      "price_conflict", "inconsistent_snapshot_basis"}
    active_dates = [day for day in expected if day not in suspended]
    tencent = indexed.get("tencent", {})
    if (allow_degraded and unresolved and active_dates and "tencent" in eligible
            and all(item["kind"] in fallback_kinds for item in unresolved)
            and all(day in tencent for day in active_dates)
            and not any(day in tencent for day in expected if day in suspended)):
        reasons = sorted({item["kind"] for item in unresolved})
        for item in unresolved:
            item.update(severity="warning", original_severity="error",
                        resolved_by="tencent_snapshot_fallback")
        verified = [tencent[day] for day in active_dates]
        checked = list(expected)
        for day in expected:
            proof = field_checks[str(day)]
            if day in suspended:
                proof.update(status="confirmed_suspension",
                             suspension_evidence="verified_unadjusted_checkpoint")
                continue
            values = {source: tuple(getattr(rows[day], field) for field in PRICE_FIELDS)
                      for source, rows in indexed.items() if day in rows}
            support = [source for source, value in values.items() if value == values["tencent"]]
            supporting_families = {families[source] for source in support}
            prior = {key: proof[key] for key in ("status", "arbitration_level", "arbitration_reason",
                                               "selected_source", "supporting_sources") if key in proof}
            proof.update(status="accepted_with_warning", selected_source="tencent",
                         arbitration_level="tencent_snapshot_fallback",
                         arbitration_reason="unresolved_validation_uses_complete_tencent_series",
                         prior_arbitration=prior, fallback_reasons=reasons,
                         supporting_sources=support, witness_sources=support[:2],
                         supporting_family_count=len(supporting_families),
                         cross_verified=len(supporting_families) >= 2,
                         dissenting_sources=sorted(set(values) - set(support)),
                         source_values={source: list(map(str, value)) for source, value in values.items()})
        issue("tencent_snapshot_fallback", {"source": "tencent", "resolved_errors": reasons,
              "price_dates": len(active_dates), "policy": "prefer_tencent_when_validation_unresolved"},
              severity="warning")
    return verified, checked, issues


def _suspensions(conn, symbol, floor, end):
    # A current VERIFIED raw checkpoint plus an explicit issue from the same
    # validated run is durable evidence. Mere absence in daily_bar is not.
    rows = conn.execute("""
        SELECT DISTINCT i.trade_date FROM data_issue i
        JOIN task_checkpoint c ON c.symbol = i.symbol AND c.run_id = i.run_id
        WHERE i.symbol = %s AND i.trade_date BETWEEN %s AND %s
          AND i.kind = 'confirmed_suspension' AND i.severity <> 'error'
          AND i.resolved_at IS NULL
          AND c.status = 'VERIFIED' AND i.trade_date BETWEEN c.start_date AND c.end_date
          AND c.checked_dates @> jsonb_build_array(i.trade_date::text)
          AND NOT EXISTS (
              SELECT 1 FROM task_checkpoint pending
              WHERE pending.symbol = i.symbol AND pending.status = 'PENDING'
                AND i.trade_date BETWEEN pending.start_date AND pending.end_date)
          AND NOT EXISTS (SELECT 1 FROM daily_bar b WHERE b.symbol = i.symbol AND b.trade_date = i.trade_date)
        """, (symbol, floor, end)).fetchall()
    return {row["trade_date"] for row in rows}


def _checkpoint(db, symbol):
    with db._connection() as conn:
        row = conn.execute("""
            SELECT symbol,start_date,end_date,status,run_id,snapshot_id,
                   published_start,published_end,verified_rows,expected_dates,checked_dates,report_summary
            FROM qfq_checkpoint WHERE symbol = %s
            """, (symbol,)).fetchone()
        if row and row["status"] == "VERIFIED" and row["report_summary"] is None:
            # Existing rows need only the suspension dependency and report
            # reference. Do not return their large per-day evidence to Python,
            # and do not force an expensive migration-wide backfill.
            legacy = conn.execute("""
                SELECT jsonb_build_object(
                    'symbol', symbol, 'status', status,
                    'window', jsonb_build_object('start', start_date, 'end', end_date),
                    'rule_version', report->'rule_version',
                    'confirmed_suspensions', COALESCE(report->'confirmed_suspensions', '[]'::jsonb),
                    'verified_rows', verified_rows, 'summary_only', true,
                    'report_ref', jsonb_build_object('table', 'qfq_checkpoint', 'symbol', symbol, 'run_id', run_id)
                ) AS report_summary
                FROM qfq_checkpoint WHERE symbol = %s
                """, (symbol,)).fetchone()
            row["report_summary"] = legacy["report_summary"]
        return row


def _is_current(row, floor, end, expected=None):
    return bool(row and row["status"] == "VERIFIED"
                and row["start_date"] == row["published_start"] == floor
                and row["end_date"] == row["published_end"] == end
                and row["snapshot_id"] is not None
                and (expected is None or row["expected_dates"] == [str(day) for day in expected])
                and set(row["expected_dates"]) == set(row["checked_dates"]))


def _save_snapshot(db, security, batches, expected, floor, end, run_id, failures, attempt_details=None,
                   attempted_sources=None, cleanup_failures=None, *, report_path=None,
                   collection_reason="full_window_required"):
    with db._connection() as conn:
        found = conn.execute("SELECT symbol FROM security WHERE symbol = %s FOR UPDATE",
                             (security.symbol,)).fetchone()
        if not found:
            raise ValueError(f"Unknown security: {security.symbol}")
        suspended = _suspensions(conn, security.symbol, floor, end)
        field_checks = {}
        verified, checked, issues = _validate(security, batches, expected, floor, end, suspended, field_checks)
        if failures:
            issues.append({"kind": "source_failure", "date": None, "severity": "warning", "detail": {"failures": failures}})
        if cleanup_failures:
            issues.append({"kind": "source_cleanup_failure", "date": None, "severity": "warning",
                           "detail": {"failures": cleanup_failures}})
        complete = not any(issue.get("severity", "error") == "error" for issue in issues) and checked == expected
        reference = {"table": "qfq_checkpoint", "symbol": security.symbol, "run_id": str(run_id)}
        if report_path is not None:
            reference["path"] = str(Path(report_path).resolve())
        report = _plain({"symbol": security.symbol, "status": "VERIFIED" if complete else "PENDING",
                          "report_ref": reference,
                         "window": {"start": floor, "end": end},
                         "rule_version": QFQ_RULE_VERSION,
                         "collection_mode": "full_refresh", "collection_reason": collection_reason,
                         "sources": [batch.source for batch in batches], "attempted_sources": attempted_sources or [],
                         "expected_dates": expected, "checked_dates": checked, "field_checks": field_checks,
                         "issues": issues, "failures": failures, "cleanup_failures": cleanup_failures or [],
                         "attempt_failures": attempt_details or [],
                         "source_raw_ids": {b.source: b.raw_ids for b in batches},
                         "source_metadata": {b.source: b.metadata for b in batches},
                         "confirmed_suspensions": sorted(suspended & set(expected)),
                          "matching_rows": len(verified), "verified_rows": len(verified) if complete else 0,
                          "arbitration_counts": dict(Counter(
                              proof["arbitration_level"] for proof in field_checks.values()
                              if "arbitration_level" in proof))})
        if report_path is not None:
            # Archive before commit. Local I/O errors propagate as local errors,
            # never as a provider failure or a lower-confidence price decision.
            path = Path(report_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".tmp")
            _durable_write(temporary, report)
            temporary.replace(path)
        conn.execute("""
            INSERT INTO qfq_checkpoint
                (symbol,start_date,end_date,status,run_id,expected_dates,checked_dates,report,report_summary)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (symbol) DO UPDATE SET
                start_date=EXCLUDED.start_date,end_date=EXCLUDED.end_date,status=EXCLUDED.status,
                run_id=EXCLUDED.run_id,expected_dates=EXCLUDED.expected_dates,
                checked_dates=EXCLUDED.checked_dates,report=EXCLUDED.report,
                report_summary=EXCLUDED.report_summary,updated_at=now()
            """, (security.symbol, floor, end, report["status"], run_id,
                    Jsonb(_plain(expected)), Jsonb(_plain(checked)), Jsonb(report), Jsonb(qfq_report_summary(report))))
        if complete:
            snapshot_id = str(uuid4())
            # Delete every historical row for this stock, including rows outside
            # a changed floor/end, so a single stock never mixes qfq anchors.
            conn.execute("DELETE FROM daily_bar_qfq WHERE symbol = %s", (security.symbol,))
            quality = Jsonb({"source_raw_ids": report["source_raw_ids"],
                             "adjustment_anchor": "provider_latest_at_fetch",
                             "window": report["window"], "rule_version": QFQ_RULE_VERSION})
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO daily_bar_qfq
                        (symbol,trade_date,open,high,low,close,snapshot_id,verified_run,quality)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """, [(security.symbol, bar.date, bar.open, bar.high, bar.low, bar.close,
                            snapshot_id, run_id, Jsonb({**quality.obj, "price_check": field_checks[str(bar.date)]})) for bar in verified])
            conn.execute("""
                UPDATE qfq_checkpoint SET snapshot_id=%s,published_start=%s,published_end=%s,
                    published_run=%s,verified_rows=%s,published_at=now() WHERE symbol=%s
                """, (snapshot_id, floor, end, run_id, len(verified), security.symbol))
        return report


def collect_qfq_security(config, db, transport, security: Security, calendar, floor: date,
                         end: date, run_id: str, *, refresh=False, fetch_source, failure_policy) -> dict:
    """Extend unchanged history, or replace a changed whole-stock price basis."""
    from .qfq_incremental import eligible, history_matches, load_history, save_incremental
    market = security.symbol[:2]
    sources = list(config.qfq_sources[market]) + list(getattr(config, "qfq_fallback_sources", {}).get(market, []))
    if len(sources) < 2 or len(set(sources)) != len(sources) or not set(sources) <= QFQ_SOURCES:
        raise ValueError("qfq sources require at least two distinct supported suppliers")
    expected = _expected(security, calendar, floor, end)
    row = _checkpoint(db, security.symbol)
    result = {"status": "PENDING", "verified_rows": 0, "expected_sessions": len(expected),
              "checked_sessions": 0, "errors": 0, "warnings": 0,
              "source_failures": 0, "transient_source_failures": 0, "permanent_source_failures": 0,
              "retry_attempts": 0, "retryable": False, "stop_policy": None, "failure_details": [],
              "unresolved_source_failure": False, "attempted_sources": []}
    if not refresh and _is_current(row, floor, end, expected):
        confirmed = row["report_summary"].get("confirmed_suspensions", [])
        dependencies_current = True
        if confirmed:
            # Raw repair can invalidate an earlier suspension decision without
            # changing the requested qfq cutoff. Only snapshots that depended
            # on such evidence need this extra database read before skipping.
            with db._connection() as conn:
                active = _suspensions(conn, security.symbol, floor, end)
            dependencies_current = set(confirmed) <= {str(day) for day in active}
        if dependencies_current:
            result.update(status="SKIPPED", checked_sessions=len(expected), report=row["report_summary"])
            return result
    providers = {"tencent": TencentQfqProvider(transport), "eastmoney": EastMoneyQfqProvider(transport)}
    if set(sources) - set(providers):
        from .qfq_extra import extra_qfq_providers
        providers.update(extra_qfq_providers(transport))
    batches, failures, attempt_details, retryable_errors = [], [], [], []
    with db._connection() as conn:
        suspended = _suspensions(conn, security.symbol, floor, end)
    cleanup_failures = []
    cached, failed_sources = {}, set()
    full_sohu, history, extending = None, None, False
    collection_reason = "explicit_refresh" if refresh else "no_verified_incremental_baseline"

    def fetch(source, left):
        key = (source, left, end)
        if key in cached:
            return cached[key]
        if source in failed_sources:
            return None
        if source not in result["attempted_sources"]:
            result["attempted_sources"].append(source)
        batch, attempts_failed, error = fetch_source(
            transport, providers[source], security.symbol, left, end, config.source_attempts)
        attempt_details.extend({"source": source, "window": {"start": str(left), "end": str(end)},
                                **failure} for failure in attempts_failed)
        result["retry_attempts"] += len(attempts_failed) if error is None else max(0, len(attempts_failed) - 1)
        if error is None:
            if batch is None:
                raise ValueError("fetch_source returned neither batch nor error")
            cached[key] = batch
            return batch
        if not isinstance(error, (SourceError, ProviderError)):
            raise error
        policy = failure_policy(error)
        retryable_errors.append(isinstance(error, SourceError) and policy["restartable"])
        failures.append({"source": source, "error": f"{type(error).__name__}: {error}",
                         "attempts": attempts_failed, "price_basis": "qfq", "failure_scope": "source", **policy})
        result["source_failures"] += 1
        result["transient_source_failures" if policy["restartable"] else "permanent_source_failures"] += 1
        # A fallback to a broader window must not restart an exhausted or
        # paused supplier merely because the request dates changed.
        failed_sources.add(source)
        return None

    def valid_window(values, dates, left, *, strict=False, require_sohu=False):
        checks = {}
        verified, checked, issues = _validate(security, values, dates, left, end, suspended, checks,
                                              allow_degraded=not strict)
        return (checked == dates and not any(issue.get("severity", "error") == "error" for issue in issues)
                and (not require_sohu or
                     (any(value.source == "sohu" and _source_contract_valid(value, security.symbol, left, end)
                          for value in values)
                      and all("sohu" in checks[str(bar.date)]["supporting_sources"] for bar in verified))))

    def fetch_window(left, dates, *, incremental=False):
        values = []
        for source in sources:
            if len(values) >= 2 and valid_window(values, dates, left, strict=True, require_sohu=incremental):
                break
            if incremental and source == "sohu":
                # Sohu has no bounded daily endpoint. Reuse the single full
                # response that established unchanged historical prices.
                metadata = dict(full_sohu.metadata)
                metadata.update(requested_start=str(left), requested_end=str(end),
                                upstream_requested_window={"start": str(floor), "end": str(end)})
                value = Batch("sohu", security.symbol,
                              [bar for bar in full_sohu.bars if left <= bar.date <= end],
                              list(full_sohu.raw_ids), metadata)
            else:
                value = fetch(source, left)
            if value is not None:
                values.append(value)
        return values

    try:
        if expected:
            if (not refresh and "sohu" in config.qfq_sources[market]
                    and eligible(row, floor, end, expected)):
                history = load_history(db, row)
                full_sohu = fetch("sohu", floor)
                if (full_sohu is not None and
                        history_matches(row, history, full_sohu, expected, floor, end, suspended)):
                    left = row["end_date"] + timedelta(days=1)
                    added_dates = [day for day in expected if day >= left]
                    batches = fetch_window(left, added_dates, incremental=True)
                    extending = valid_window(batches, added_dates, left, require_sohu=True)
                    collection_reason = "unchanged_history" if extending else "new_window_requires_full_basis"
                else:
                    collection_reason = "history_changed_or_unproven"
            if not extending:
                batches = fetch_window(floor, expected)
    finally:
        original = sys.exc_info()[1]
        cleanup_error = None
        for source, provider in providers.items():
            try:
                provider.close()
            except (SourceError, ProviderError) as error:
                cleanup_failures.append({"source": source, "phase": "close", "price_basis": "qfq",
                                         "failure_scope": "source", "error": f"{type(error).__name__}: {error}",
                                         "raw_id": getattr(error, "raw_id", None)})
            except Exception as error:
                cleanup_error = cleanup_error or error
                if original is not None:
                    original.add_note(f"{source} cleanup also failed: {type(error).__name__}: {error}")
        if cleanup_error is not None and original is None:
            raise cleanup_error
    data_dir = getattr(config, "data_dir", None)
    report_path = (Path(data_dir) / "reports" / "qfq" / str(run_id) / f"{security.symbol}.json"
                   if data_dir is not None else None)
    if extending:
        report = save_incremental(db, security, row, history, full_sohu, batches, expected, floor, end,
                                  run_id, failures, attempt_details, result["attempted_sources"], cleanup_failures,
                                  report_path=report_path)
    else:
        report = _save_snapshot(db, security, batches, expected, floor, end, run_id, failures, attempt_details,
                               result["attempted_sources"], cleanup_failures, report_path=report_path,
                               collection_reason=collection_reason)
    retry_kinds = {"insufficient_sources", "missing_session", "missing_source_for_suspension", "source_failure"}
    unresolved = [issue for issue in report["issues"] if issue.get("severity", "error") == "error"]
    excluded = {issue["detail"]["source"] for issue in report["issues"] if issue["kind"] == "invalid_source_contract"}
    potential = (set(report["sources"]) - excluded) | {failure["source"] for failure in failures if failure["restartable"]}
    result["retryable"] = (report["status"] == "PENDING" and any(retryable_errors) and len(potential) >= 2
                           and all(issue["kind"] in retry_kinds for issue in unresolved))
    result["unresolved_source_failure"] = bool(failures and unresolved
                                                and all(issue["kind"] in retry_kinds for issue in unresolved))
    result.update(status=report["status"], verified_rows=report["verified_rows"],
                  checked_sessions=len(report["checked_dates"]), errors=len(unresolved),
                  warnings=len(report["issues"]) - len(unresolved),
                  failure_details=_plain(failures), report=report)
    return result


def qfq_progress(db, symbols: list[str], floor: date, end: date) -> dict:
    """Read snapshot coverage; a retained old snapshot is not current coverage."""
    symbols = sorted(set(symbols))
    with db._connection() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.execute("SET LOCAL statement_timeout = '10000ms'")
        exists = conn.execute("SELECT to_regclass('qfq_checkpoint') AS name").fetchone()
        rows = (conn.execute("""
                    SELECT symbol,start_date,end_date,status,snapshot_id,
                           published_start,published_end,verified_rows,expected_dates,checked_dates
                    FROM qfq_checkpoint WHERE symbol = ANY(%s)
                    """, (symbols,)).fetchall()
                if exists and exists["name"] else [])
    current = [row for row in rows if _is_current(row, floor, end)]
    complete = {row["symbol"] for row in current}
    visited = [row for row in rows if row["start_date"] == floor and row["end_date"] == end]
    published_ends = [row["published_end"] for row in rows if row["published_end"]]
    return {"symbols_total": len(symbols), "complete_symbols": len(complete),
            "pending_symbols": [symbol for symbol in symbols if symbol not in complete],
            "visited_symbols": sorted(row["symbol"] for row in visited), "visited_count": len(visited),
            "stale_symbols": sorted(row["symbol"] for row in rows if row["snapshot_id"] and row["symbol"] not in complete),
            "verified_rows": sum(row["verified_rows"] for row in current),
            "expected_sessions": sum(len(row["expected_dates"]) for row in visited),
            "checked_sessions": sum(len(row["checked_dates"]) for row in current),
            "snapshot_end_min": str(min(published_ends)) if published_ends else None,
            "snapshot_end_max": str(max(published_ends)) if published_ends else None}
