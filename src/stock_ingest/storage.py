"""PostgreSQL persistence and the publication boundary for validated prices.

Raw HTTP bodies live in the response archive. ``raw_ids`` are archive UUIDs;
the corresponding archive metadata records each body's SHA-256 digest.
"""
from __future__ import annotations

import hashlib
import json
import threading
import uuid
from contextlib import contextmanager
from dataclasses import asdict
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterator

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .models import Bar, Batch, CheckResult, Industry, Security
from .validation import PRICE_FIELDS, _invalid_bar, _numeric_consensus, validate_amount_tolerance_cny, verify


def _json_default(value: Any) -> str:
    if isinstance(value, (date, datetime, Decimal, uuid.UUID)):
        return str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def _plain(value: Any) -> Any:
    return json.loads(json.dumps(value, default=_json_default, ensure_ascii=False))


def _digest(value: Any) -> str:
    body = json.dumps(value, default=_json_default, ensure_ascii=False,
                      sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def _continuous_starts(symbols: list[str], floor: date, rows: list[dict]) -> dict[str, date]:
    """The shared checkpoint rule used by collection and read-only monitoring."""
    starts = dict.fromkeys(symbols, floor)
    by_symbol: dict[str, list[dict]] = {}
    for row in rows:
        by_symbol.setdefault(row["symbol"], []).append(row)
    for symbol, windows in by_symbol.items():
        next_date = floor
        for window in windows:
            if window["status"] != "VERIFIED":
                continue
            if window["start_date"] > next_date:
                break
            if window["end_date"] >= next_date:
                next_date = (window["end_date"] + timedelta(days=1)
                             if window["end_date"] < date.max else date.max)
        for window in windows:
            if window["status"] == "PENDING" and window["start_date"] < next_date:
                next_date = max(floor, min(next_date, window["start_date"]))
        starts[symbol] = next_date
    return starts


def _source_family(batch: Batch) -> str:
    family = batch.metadata.get("source_family", batch.source)
    if not isinstance(family, str) or not family:
        raise ValueError("Source family must be a nonempty string")
    return family


def _has_evidence(batch: Batch) -> bool:
    family = batch.metadata.get("source_family", batch.source)
    return (batch.metadata.get("adjustment") == "unadjusted" and bool(batch.raw_ids)
            and isinstance(family, str) and bool(family))


def _valid_activity(bar: Bar) -> bool:
    return all(value is None or isinstance(value, Decimal) and value.is_finite() and value >= 0
               for value in (bar.volume, bar.amount))


def _family_support(batches: dict[str, Batch], voters: dict[str, Bar], predicate) -> set[str]:
    """Correlated endpoints vote once, only when their participating rows agree."""
    groups: dict[str, list[str]] = {}
    for source in voters:
        groups.setdefault(_source_family(batches[source]), []).append(source)
    return {family for family, sources in groups.items() if all(predicate(source) for source in sources)}


def _multi_witnesses(symbol: str, batches: list[Batch], result: CheckResult, *,
                     amount_tolerance_cny: Decimal = Decimal("0")) -> dict[date, tuple[str, str]]:
    """Recheck concrete observations at the publication boundary, not just labels."""
    by_source = {batch.source: batch for batch in batches}
    if len(by_source) != len(batches) or any(not batch.source for batch in batches):
        raise ValueError("Participating source names must be unique and nonempty")
    if any(batch.symbol != symbol for batch in batches):
        raise ValueError("Batch security differs from task security")
    published = {bar.date: bar for bar in result.verified}
    witnesses = {}
    for day in result.checked_dates:
        proof = result.field_checks.get(str(day), {})
        candidates = {source: [bar for bar in batch.bars if bar.date == day]
                      for source, batch in by_source.items() if _has_evidence(batch)}
        unique = {source: rows[0] for source, rows in candidates.items() if len(rows) == 1
                  and _valid_activity(rows[0])
                  and (rows[0].is_trading is False or _invalid_bar(rows[0]) is None)}
        if day not in published:
            suspended = {source: bar for source, bar in unique.items() if bar.is_trading is False}
            contrary = any(bar.is_trading is True or (bar.volume is not None and bar.volume > 0)
                           or (bar.amount is not None and bar.amount > 0) for bar in unique.values())
            if (proof.get("status") != "confirmed_suspension" or not suspended or contrary
                    or not any(i.kind == "confirmed_suspension" and i.date == day
                               and i.severity != "error" for i in result.issues)):
                raise ValueError("Checked date without a bar requires explicit suspension evidence")
            continue
        bar = published[day]
        if _invalid_bar(bar):
            raise ValueError("Cannot publish an invalid bar")
        if any(row.is_trading is False for row in unique.values()):
            raise ValueError("Cannot publish a bar with explicit suspension evidence")
        eligible = {source: row for source, row in unique.items()
                    if row.is_trading is not False and _invalid_bar(row) is None}
        if eligible and all(row.volume == 0 and (row.amount is None or row.amount == 0)
                            for row in eligible.values()):
            raise ValueError("Cannot publish zero activity without suspension evidence")
        same_prices = lambda source: all(getattr(eligible[source], field) == getattr(bar, field)
                                         for field in PRICE_FIELDS)
        supporting = _family_support(by_source, eligible, same_prices)
        voting_families = {_source_family(by_source[source]) for source in eligible}
        declared = proof.get("witness_sources", [])
        if (not isinstance(declared, list) or len(declared) < 2
                or len(set(declared)) != len(declared)
                or any(source not in eligible or not same_prices(source)
                       or _source_family(by_source[source]) not in supporting for source in declared)):
            raise ValueError("Publication lacks matching independent OHLC witness sources")
        if len(supporting) < 2 or len(supporting) * 2 <= len(voting_families):
            raise ValueError("Publication requires a strict majority of independent source families")
        first = declared[0]
        second = next((source for source in declared[1:]
                       if _source_family(by_source[source]) != _source_family(by_source[first])), None)
        if second is None:
            raise ValueError("Publication requires two different source families")
        witnesses[day] = (first, second)
        for field in ("volume", "amount"):
            value = getattr(bar, field)
            audited, audited_proof, conflict = _numeric_consensus(
                field, by_source, eligible, {source: _source_family(by_source[source]) for source in eligible},
                amount_tolerance_cny=amount_tolerance_cny,
            )
            if conflict or value != audited:
                raise ValueError("Published optional value lacks independent consensus evidence")
            field_proof = proof.get(field)
            if (not isinstance(field_proof, dict)
                    or sorted(field_proof.get("supporting_sources", [])) != audited_proof["supporting_sources"]):
                raise ValueError("Published optional value lacks independent consensus evidence")
            if field == "amount" and (amount_tolerance_cny > 0 or "tolerance_cny" in field_proof):
                if field_proof != audited_proof or proof.get("amount_tolerance_cny") != str(amount_tolerance_cny):
                    raise ValueError("Published amount proof differs from configured tolerance evidence")
            if value is None:
                if field_proof.get("value") is not None:
                    raise ValueError("Published optional value differs from its decision")
                continue
            try:
                if Decimal(str(field_proof.get("value"))) != value:
                    raise ValueError("Published optional value differs from its decision")
            except InvalidOperation as error:
                raise ValueError("Published optional value differs from its decision") from error
    return witnesses


_DDL = """
CREATE TABLE IF NOT EXISTS security (
    symbol TEXT PRIMARY KEY CHECK (symbol ~ '^(sh|sz|bj)\\.[0-9]{6}$'),
    name TEXT NOT NULL CHECK (length(name) > 0),
    listed_date DATE,
    delisted_date DATE,
    status TEXT NOT NULL,
    source TEXT NOT NULL,
    raw_ids JSONB NOT NULL DEFAULT '[]',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (delisted_date IS NULL OR listed_date IS NULL OR delisted_date >= listed_date)
);
CREATE TABLE IF NOT EXISTS stock_industry (
    symbol TEXT NOT NULL REFERENCES security(symbol),
    as_of DATE NOT NULL,
    standard TEXT NOT NULL DEFAULT 'SW2021' CHECK (standard = 'SW2021'),
    l1_code TEXT, l1_name TEXT, l2_code TEXT, l2_name TEXT, l3_code TEXT, l3_name TEXT,
    status TEXT NOT NULL, source TEXT NOT NULL,
    raw_ids JSONB NOT NULL, detail TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, as_of, source)
);
ALTER TABLE stock_industry ADD COLUMN IF NOT EXISTS l3_name TEXT;
CREATE TABLE IF NOT EXISTS stock_sector_tag_snapshot (
    id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL REFERENCES security(symbol),
    source TEXT NOT NULL CHECK (source = 'ths'),
    observed_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status = 'complete'),
    coverage_scope TEXT NOT NULL CHECK (coverage_scope IN ('f10_regular_concepts', 'f10_industry')),
    raw_ids JSONB NOT NULL CHECK (jsonb_array_length(raw_ids) > 0),
    detail TEXT NOT NULL,
    UNIQUE (symbol, source, coverage_scope, observed_at)
);
CREATE INDEX IF NOT EXISTS stock_sector_tag_snapshot_lookup
    ON stock_sector_tag_snapshot (symbol, source, observed_at DESC);
CREATE TABLE IF NOT EXISTS stock_sector_tag (
    snapshot_id TEXT NOT NULL REFERENCES stock_sector_tag_snapshot(id),
    namespace TEXT NOT NULL,
    tag_type TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    PRIMARY KEY (snapshot_id, namespace, tag_type, code),
    CHECK ((namespace = 'ths_index' AND tag_type = 'concept' AND code ~ '^88[0-9]{4}\\.TI$')
        OR (namespace = 'ths_f10_industry' AND tag_type IN ('industry_l1', 'industry_l2', 'industry_l3')
            AND length(trim(code)) > 0))
);
CREATE TABLE IF NOT EXISTS ingestion_run (
    id UUID PRIMARY KEY,
    start_date DATE NOT NULL, end_date DATE NOT NULL,
    symbols JSONB NOT NULL, config JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'running',
    summary JSONB NOT NULL DEFAULT '{}',
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ,
    CHECK (end_date >= start_date)
);
CREATE TABLE IF NOT EXISTS source_observation (
    id TEXT PRIMARY KEY CHECK (length(id) = 64),
    source TEXT NOT NULL,
    symbol TEXT NOT NULL REFERENCES security(symbol),
    trade_date DATE NOT NULL,
    value JSONB NOT NULL, raw_ids JSONB NOT NULL, metadata JSONB NOT NULL,
    first_seen_run UUID NOT NULL REFERENCES ingestion_run(id),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS observation_lookup
    ON source_observation (symbol, trade_date, source);
CREATE TABLE IF NOT EXISTS daily_bar (
    symbol TEXT NOT NULL REFERENCES security(symbol),
    trade_date DATE NOT NULL,
    price_basis TEXT NOT NULL DEFAULT 'unadjusted' CHECK (price_basis = 'unadjusted'),
    open NUMERIC NOT NULL, high NUMERIC NOT NULL,
    low NUMERIC NOT NULL, close NUMERIC NOT NULL,
    volume NUMERIC, amount NUMERIC,
    primary_observation TEXT NOT NULL REFERENCES source_observation(id),
    secondary_observation TEXT NOT NULL REFERENCES source_observation(id),
    quality JSONB NOT NULL,
    verification_state TEXT NOT NULL DEFAULT 'VERIFIED' CHECK (verification_state = 'VERIFIED'),
    verified_run UUID NOT NULL REFERENCES ingestion_run(id),
    verified_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    CHECK (low > 0 AND low <= open AND low <= close AND high >= open AND high >= close),
    CHECK (volume IS NULL OR volume >= 0),
    CHECK (amount IS NULL OR amount >= 0),
    CHECK (primary_observation <> secondary_observation)
);
CREATE TABLE IF NOT EXISTS task_checkpoint (
    symbol TEXT NOT NULL REFERENCES security(symbol),
    start_date DATE NOT NULL, end_date DATE NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('VERIFIED', 'PENDING')),
    run_id UUID NOT NULL REFERENCES ingestion_run(id),
    expected_dates JSONB NOT NULL, checked_dates JSONB NOT NULL,
    verified_rows INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, start_date, end_date)
);
CREATE TABLE IF NOT EXISTS data_issue (
    id TEXT PRIMARY KEY CHECK (length(id) = 64),
    run_id UUID NOT NULL REFERENCES ingestion_run(id),
    symbol TEXT NOT NULL REFERENCES security(symbol),
    trade_date DATE, kind TEXT NOT NULL, severity TEXT NOT NULL,
    detail JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS issue_run_lookup ON data_issue (run_id, symbol);
"""


class Database:
    def __init__(self, dsn: str, *, schema: str = "public",
                 amount_tolerance_cny: Decimal = Decimal("0")) -> None:
        self.dsn = dsn
        self.schema = schema
        self.amount_tolerance_cny = validate_amount_tolerance_cny(amount_tolerance_cny)
        # Collection is serial. One connection is sufficient; the lock also
        # prevents concurrent readers from accidentally sharing a transaction.
        self._connection_lock = threading.RLock()
        self._shared_connection: psycopg.Connection | None = None

    def close(self) -> None:
        """Release the bounded connection; a later operation may reconnect."""
        with self._connection_lock:
            conn, self._shared_connection = self._shared_connection, None
            if conn is not None:
                conn.close()

    def __del__(self):
        # CLI/monitor owners close explicitly; this covers short-lived callers
        # and partially initialized objects without retaining idle backends.
        try:
            self.close()
        except Exception:
            pass

    @contextmanager
    def _connection(self, *, connect_timeout: int = 30,
                    read_only: bool = False) -> Iterator[psycopg.Connection]:
        # Each lease is a complete transaction, not an idle transaction held
        # across network requests. Allow HDD/pagefile startup delays once;
        # monitor callers retain their shorter explicit connection deadline.
        # Never replay a write after an uncertain
        # commit: discard a failed connection and let the caller handle it.
        with self._connection_lock:
            conn = self._shared_connection
            if conn is None or conn.closed:
                conn = psycopg.connect(self.dsn, row_factory=dict_row,
                                       connect_timeout=connect_timeout, autocommit=True)
                self._shared_connection = conn
            try:
                with conn.transaction():
                    if read_only:
                        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        conn.execute("SET LOCAL statement_timeout = '10000ms'")
                    conn.execute(sql.SQL("SET LOCAL search_path TO {}")
                                 .format(sql.Identifier(self.schema)))
                    yield conn
            except (psycopg.OperationalError, psycopg.InterfaceError):
                # Connection failures and server cancellations never leak an
                # aborted transaction into the next stock or monitor read.
                self.close()
                raise

    def init_schema(self) -> None:
        with self._connection() as conn:
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}")
                         .format(sql.Identifier(self.schema)))
            conn.execute(_DDL)

    @staticmethod
    def _upsert_securities(conn: psycopg.Connection, securities: list[Security]) -> None:
        with conn.cursor() as cur:
            cur.executemany("""
                    INSERT INTO security
                        (symbol, name, listed_date, delisted_date, status, source, raw_ids)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol) DO UPDATE SET
                        name = EXCLUDED.name,
                        listed_date = COALESCE(EXCLUDED.listed_date, security.listed_date),
                        delisted_date = COALESCE(EXCLUDED.delisted_date, security.delisted_date),
                        status = EXCLUDED.status, source = EXCLUDED.source,
                        raw_ids = EXCLUDED.raw_ids, updated_at = now()
                """, [(s.symbol, s.name, s.listed_date, s.delisted_date,
                        s.status, s.source, Jsonb(list(s.raw_ids))) for s in securities])

    def upsert_securities(self, securities: list[Security]) -> None:
        """Upsert individual/imported rows without changing market membership."""
        with self._connection() as conn:
            self._upsert_securities(conn, securities)

    def sync_security_snapshot(self, securities: list[Security]) -> None:
        """Atomically replace current membership, retaining all historical data.

        The caller must finish its source completeness checks before invoking
        this full-snapshot operation. Empty markets and duplicate identities
        are rejected here as an additional guard against destructive partials.
        """
        symbols = [security.symbol for security in securities]
        if len(symbols) != len(set(symbols)):
            raise ValueError("Security snapshot contains duplicate symbols")
        markets = {symbol.split(".", 1)[0] for symbol in symbols}
        if not {"sh", "sz", "bj"}.issubset(markets):
            raise ValueError("Security snapshot must include nonempty SH, SZ and BJ markets")
        with self._connection() as conn:
            # Serialize snapshots with all security writes; a failed upsert
            # rolls back both metadata changes and membership changes.
            conn.execute("LOCK TABLE security IN SHARE ROW EXCLUSIVE MODE")
            self._upsert_securities(conn, securities)
            conn.execute("""
                UPDATE security SET status = 'not_in_latest_snapshot', updated_at = now()
                WHERE status = 'listed' AND NOT (symbol = ANY(%s))
                """, (symbols,))

    def upsert_industries(self, industries: list[Industry]) -> None:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO stock_industry
                        (symbol, as_of, l1_code, l1_name, l2_code, l2_name,
                         l3_code, l3_name, status, source, raw_ids, detail)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, as_of, source) DO UPDATE SET
                        l1_code = EXCLUDED.l1_code, l1_name = EXCLUDED.l1_name,
                        l2_code = EXCLUDED.l2_code, l2_name = EXCLUDED.l2_name,
                        l3_code = EXCLUDED.l3_code, l3_name = EXCLUDED.l3_name,
                        status = EXCLUDED.status,
                        raw_ids = EXCLUDED.raw_ids, detail = EXCLUDED.detail,
                        updated_at = now()
                    """, [(i.symbol, i.as_of, i.l1_code, i.l1_name, i.l2_code,
                            i.l2_name, i.l3_code, i.l3_name, i.status, i.source,
                            Jsonb(list(i.raw_ids)), i.detail) for i in industries])

    def industry_name_raw_ids(self) -> list[str]:
        """Archived evidence needed to fill names without guessing index codes."""
        with self._connection(read_only=True) as conn:
            rows = conn.execute("""
                SELECT DISTINCT jsonb_array_elements_text(raw_ids) AS raw_id
                FROM stock_industry WHERE source = 'swsresearch'
                AND status = 'mapped' AND l3_name IS NULL
                """).fetchall()
        return [row['raw_id'] for row in rows]

    def backfill_industry_names(self, dictionary: dict, raw_id: str) -> int:
        """Only fill absent names whose existing evidence and parents match."""
        with self._connection() as conn:
            return conn.execute("""
                UPDATE stock_industry AS i SET l3_name = d.name
                FROM jsonb_to_recordset(%s) AS d(code text, p1 text, p2 text, name text)
                WHERE i.source = 'swsresearch' AND i.standard = 'SW2021'
                  AND i.status = 'mapped' AND i.l3_name IS NULL
                  AND i.l3_code = d.code AND i.l1_code = d.p1 AND i.l2_code = d.p2
                  AND i.raw_ids ? %s
                """, (Jsonb([{'code': code, 'p1': value[0], 'p2': value[2], 'name': value[4]}
                              for code, value in dictionary.items()]), raw_id)).rowcount

    def save_stock_sector_tags(self, snapshot: dict) -> str:
        # Publication is atomic. A parse/HTTP failure never calls this method,
        # so a failed refresh cannot remove the last observed affiliations.
        from .stock_tags import validate_snapshot

        validate_snapshot(snapshot)
        snapshot_id = _digest(snapshot)
        with self._connection() as conn:
            conn.execute("""
                INSERT INTO stock_sector_tag_snapshot
                    (id, symbol, source, observed_at, status, coverage_scope, raw_ids, detail)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """, (snapshot_id, snapshot['symbol'], snapshot['source'], snapshot['observed_at'],
                      snapshot['status'], snapshot['coverage_scope'], Jsonb(snapshot['raw_ids']), snapshot['detail']))
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO stock_sector_tag (snapshot_id, namespace, tag_type, code, name)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (snapshot_id, namespace, tag_type, code) DO NOTHING
                    """, [(snapshot_id, tag['namespace'], tag['tag_type'], tag['code'], tag['name'])
                          for tag in snapshot['tags']])
        return snapshot_id

    def get_securities(self, symbols: list[str] | None = None) -> list[Security]:
        with self._connection() as conn:
            rows = conn.execute("""
                SELECT symbol, name, listed_date, delisted_date, status, source, raw_ids
                FROM security
                WHERE (%s::text[] IS NULL AND status = 'listed') OR symbol = ANY(%s::text[])
                ORDER BY symbol
                """, (symbols, symbols)).fetchall()
        return [Security(**{**row, "raw_ids": tuple(row["raw_ids"])}) for row in rows]

    def get_industry_status(self, symbols: list[str]) -> dict[str, str]:
        if not symbols:
            return {}
        with self._connection() as conn:
            rows = conn.execute("""
                SELECT DISTINCT ON (symbol) symbol, status FROM stock_industry
                WHERE symbol = ANY(%s) ORDER BY symbol, as_of DESC, updated_at DESC
                """, (symbols,)).fetchall()
        return {r["symbol"]: r["status"] for r in rows}

    def start_run(self, start: date, end: date, symbols: list[str],
                  config: dict[str, Any]) -> str:
        if end < start:
            raise ValueError("end precedes start")
        run_id = str(uuid.uuid4())
        with self._connection() as conn:
            conn.execute("""
                INSERT INTO ingestion_run (id, start_date, end_date, symbols, config)
                VALUES (%s, %s, %s, %s, %s)
                """, (run_id, start, end, Jsonb(symbols), Jsonb(_plain(config))))
        return run_id

    @staticmethod
    def _save_observations(conn: psycopg.Connection, run_id: str, symbol: str,
                           batch: Batch | None) -> dict[date, list[tuple[Bar, str]]]:
        result: dict[date, list[tuple[Bar, str]]] = {}
        if batch is None:
            return result
        if batch.symbol != symbol:
            raise ValueError("Batch security differs from task security")
        for bar in batch.bars:
            content = {"source": batch.source, "symbol": symbol,
                       "value": asdict(bar), "raw_ids": batch.raw_ids,
                       "metadata": batch.metadata}
            observation_id = _digest(content)
            conn.execute("""
                INSERT INTO source_observation
                    (id, source, symbol, trade_date, value, raw_ids, metadata, first_seen_run)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """, (observation_id, batch.source, symbol, bar.date,
                        Jsonb(_plain(asdict(bar))), Jsonb(batch.raw_ids),
                        Jsonb(_plain(batch.metadata)), run_id))
            result.setdefault(bar.date, []).append((bar, observation_id))
        return result

    @staticmethod
    def _matching_observation(bar: Bar, observations: dict) -> str:
        matches = [observation_id for candidate, observation_id in observations.get(bar.date, [])
                   if (candidate.open, candidate.high, candidate.low, candidate.close)
                   == (bar.open, bar.high, bar.low, bar.close)]
        if not matches:
            raise ValueError(f"Verified bar {bar.date} lacks matching source prices")
        return matches[0]

    @staticmethod
    def _validate_result_window(result: CheckResult, start: date, end: date) -> None:
        if end < start:
            raise ValueError("end precedes start")
        if any(not start <= d <= end for d in result.expected_dates + result.checked_dates):
            raise ValueError("Check dates outside requested window")
        if any(not start <= b.date <= end for b in result.verified):
            raise ValueError("Verified bar outside requested window")
        if len({b.date for b in result.verified}) != len(result.verified):
            raise ValueError("Duplicate verified date")
        verified_dates = {bar.date for bar in result.verified}
        if not (verified_dates.issubset(result.expected_dates)
                and verified_dates.issubset(result.checked_dates)):
            raise ValueError("Verified dates must be both expected and checked")

    def save_result(self, run_id: str, symbol: str, primary: Batch | None,
                    secondary: Batch | None, result: CheckResult,
                    start: date, end: date) -> None:
        """Keep the established two-source publication contract unchanged."""
        self._validate_result_window(result, start, end)
        independent = primary is not None and secondary is not None and primary.source != secondary.source
        if result.verified and not independent:
            raise ValueError("Publication requires two different sources")
        evidence_ready = independent and all(
            batch.metadata.get("adjustment") == "unadjusted" and bool(batch.raw_ids)
            for batch in (primary, secondary)
        )
        if result.verified and not evidence_ready:
            raise ValueError("Publication requires unadjusted prices and raw archive evidence from both sources")
        if result.verified:
            # Re-evaluate against the host's configured policy, never a tolerance
            # or an audit-enabling label supplied in the proposed proof.
            for bar in result.verified:
                if any(not any(candidate.date == bar.date and all(
                        getattr(candidate, field) == getattr(bar, field) for field in PRICE_FIELDS)
                        for candidate in batch.bars) for batch in (primary, secondary)):
                    raise ValueError(f"Verified bar {bar.date} lacks matching source prices")
            audited = verify(Security(symbol, symbol), primary, secondary, result.expected_dates, start, end,
                             amount_tolerance_cny=self.amount_tolerance_cny)
            audited_bars = {bar.date: bar for bar in audited.verified}
            if any(bar.date not in audited_bars or any(getattr(bar, field) != getattr(audited_bars[bar.date], field)
                   for field in (*PRICE_FIELDS, "volume", "amount")) for bar in result.verified):
                raise ValueError("Published value lacks configured tolerance evidence")
            for bar in result.verified:
                proof = result.field_checks.get(str(bar.date), {})
                audited_proof = audited.field_checks[str(bar.date)]
                has_tolerance = isinstance(proof.get("amount"), dict) and "tolerance_cny" in proof["amount"]
                if (self.amount_tolerance_cny > 0 or has_tolerance) and (
                        proof.get("amount") != audited_proof.get("amount")
                        or proof.get("amount_tolerance_cny") != audited_proof.get("amount_tolerance_cny")):
                    raise ValueError("Published amount proof differs from configured tolerance evidence")
        complete = (evidence_ready and not any(i.severity == "error" for i in result.issues)
                    and set(result.expected_dates).issubset(result.checked_dates))
        witnesses = {bar.date: (primary.source, secondary.source) for bar in result.verified}
        self._persist_result(run_id, symbol, [batch for batch in (primary, secondary) if batch is not None],
                             result, start, end, complete, witnesses, multi=False)

    def save_multi_result(self, run_id: str, symbol: str, batches: list[Batch], result: CheckResult,
                          start: date, end: date) -> None:
        """Publish audited consensus while retaining every participating observation."""
        self._validate_result_window(result, start, end)
        witnesses = _multi_witnesses(symbol, batches, result, amount_tolerance_cny=self.amount_tolerance_cny)
        evidence_ready = len({_source_family(batch) for batch in batches if _has_evidence(batch)}) >= 2
        complete = (evidence_ready and not any(i.severity == "error" for i in result.issues)
                    and set(result.expected_dates).issubset(result.checked_dates))
        self._persist_result(run_id, symbol, batches, result, start, end, complete, witnesses, multi=True)

    def _persist_result(self, run_id: str, symbol: str, batches: list[Batch], result: CheckResult,
                        start: date, end: date, complete: bool,
                        witnesses: dict[date, tuple[str, str]], *, multi: bool) -> None:
        verified_dates = {bar.date for bar in result.verified}
        by_source = {batch.source: batch for batch in batches}
        with self._connection() as conn:
            # Lock the security row so concurrent CLI invocations cannot race
            # publication or checkpoints for overlapping windows.
            found = conn.execute("SELECT symbol FROM security WHERE symbol = %s FOR UPDATE",
                                 (symbol,)).fetchone()
            if not found:
                raise ValueError(f"Unknown security: {symbol}")
            observations = {batch.source: self._save_observations(conn, run_id, symbol, batch)
                            for batch in batches}
            conn.execute("""
                UPDATE data_issue SET resolved_at = now()
                WHERE run_id = %s AND symbol = %s AND resolved_at IS NULL
                  AND (trade_date IS NULL OR trade_date BETWEEN %s AND %s)
                """, (run_id, symbol, start, end))
            for issue in result.issues:
                if issue.symbol != symbol:
                    raise ValueError("Issue security differs from task security")
                issue_id = _digest({"run": run_id, **asdict(issue)})
                conn.execute("""
                    INSERT INTO data_issue
                        (id, run_id, symbol, trade_date, kind, severity, detail)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET resolved_at = NULL
                    """, (issue_id, run_id, symbol, issue.date, issue.kind,
                            issue.severity, Jsonb(_plain(issue.detail))))

            # A transport failure does not refute a previous verification. Keep
            # its price and original timestamp unless new comparable evidence
            # contradicts it. Substantive conflicts withdraw only affected dates.
            existing_rows = conn.execute("""
                SELECT trade_date, open, high, low, close FROM daily_bar
                WHERE symbol = %s AND trade_date BETWEEN %s AND %s
                """, (symbol, start, end)).fetchall()
            existing = {row["trade_date"]: row for row in existing_rows}
            withdraw = set(verified_dates)
            unconfirmed_kinds = {
                "fetch_failed", "source_unavailable", "provider_failure", "missing_session",
                "identity_mismatch", "unknown_price_basis", "missing_provenance", "same_source",
            }
            if multi:
                unconfirmed_kinds.add("insufficient_sources")
            for issue in result.issues:
                substantive = (issue.severity == "error" and issue.kind not in unconfirmed_kinds)
                if substantive or issue.kind == "confirmed_suspension":
                    if issue.date is None:
                        withdraw.update(existing)
                    elif start <= issue.date <= end:
                        withdraw.add(issue.date)
            for batch in batches:
                if batch.metadata.get("adjustment") != "unadjusted":
                    continue
                for bar in batch.bars:
                    if multi and (not _has_evidence(batch) or not _valid_activity(bar) or _invalid_bar(bar)
                                  or sum(row.date == bar.date for row in batch.bars) != 1):
                        continue
                    old = existing.get(bar.date)
                    if old is not None and any(
                        getattr(bar, field) != old[field] for field in ("open", "high", "low", "close")
                    ):
                        withdraw.add(bar.date)
            if withdraw:
                conn.execute("DELETE FROM daily_bar WHERE symbol = %s AND trade_date = ANY(%s)",
                             (symbol, sorted(withdraw)))
            for bar in result.verified:
                if any(i.severity == "error" and (i.date is None or i.date == bar.date)
                       for i in result.issues):
                    raise ValueError("Cannot publish a bar with an unresolved error")
                primary, secondary = (by_source[source] for source in witnesses[bar.date])
                p_id = self._matching_observation(bar, observations[primary.source])
                s_id = self._matching_observation(bar, observations[secondary.source])
                quality = {"field_checks": getattr(result, "field_checks", {}).get(str(bar.date), {}),
                           "primary_source": primary.source,
                           "secondary_source": secondary.source,
                           "primary_raw_ids": primary.raw_ids,
                           "secondary_raw_ids": secondary.raw_ids}
                if multi:
                    quality.update(
                        sources=list(by_source),
                        source_families={source: batch.metadata.get("source_family", source)
                                         for source, batch in by_source.items()},
                        source_raw_ids={source: batch.raw_ids for source, batch in by_source.items()},
                        observation_ids={source: [observation_id for _, observation_id in days.get(bar.date, [])]
                                         for source, days in observations.items()},
                        witness_sources=list(witnesses[bar.date]),
                    )
                conn.execute("""
                    INSERT INTO daily_bar
                        (symbol, trade_date, open, high, low, close, volume, amount,
                         primary_observation, secondary_observation, quality, verified_run)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (symbol, bar.date, bar.open, bar.high, bar.low, bar.close,
                            bar.volume, bar.amount, p_id, s_id, Jsonb(_plain(quality)), run_id))
            if not complete:
                conn.execute("""
                    UPDATE task_checkpoint SET status = 'PENDING', updated_at = now()
                    WHERE symbol = %s AND start_date <= %s AND end_date >= %s
                    """, (symbol, end, start))
            conn.execute("""
                INSERT INTO task_checkpoint
                    (symbol, start_date, end_date, status, run_id,
                     expected_dates, checked_dates, verified_rows)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (symbol, start_date, end_date) DO UPDATE SET
                    status = EXCLUDED.status, run_id = EXCLUDED.run_id,
                    expected_dates = EXCLUDED.expected_dates,
                    checked_dates = EXCLUDED.checked_dates,
                    verified_rows = EXCLUDED.verified_rows, updated_at = now()
                """, (symbol, start, end, "VERIFIED" if complete else "PENDING", run_id,
                        Jsonb(_plain(result.expected_dates)), Jsonb(_plain(result.checked_dates)),
                        len(result.verified)))

    def pending_symbols(self, start: date, end: date, symbols: list[str]) -> list[str]:
        if not symbols:
            return []
        with self._connection() as conn:
            done = conn.execute("""
                SELECT symbol FROM task_checkpoint
                WHERE start_date = %s AND end_date = %s AND status = 'VERIFIED'
                  AND symbol = ANY(%s)
                """, (start, end, symbols)).fetchall()
        completed = {row["symbol"] for row in done}
        return [symbol for symbol in symbols if symbol not in completed]

    def pending_checkpoint_symbols(self, symbols: list[str], start: date, end: date) -> list[str]:
        """Return only known pending windows covering this entire requested range.

        An unvisited symbol, or an older failure that ends before the requested
        end, cannot authorize skipping a new optional-market collection.
        """
        if end < start:
            raise ValueError("end precedes start")
        if not symbols:
            return []
        with self._connection() as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            rows = conn.execute("""
                SELECT DISTINCT symbol FROM task_checkpoint
                WHERE symbol = ANY(%s) AND status = 'PENDING'
                  AND start_date <= %s AND end_date >= %s
                """, (symbols, start, end)).fetchall()
        pending = {row["symbol"] for row in rows}
        return [symbol for symbol in dict.fromkeys(symbols) if symbol in pending]

    def next_start_dates(self, symbols: list[str], floor: date) -> dict[str, date]:
        """Advance only through contiguous verified calendar-date windows.

        A later successful window never hides an earlier gap. Any pending
        window intersecting that prefix truncates it, including an overlapping
        recheck that begins before ``floor``.
        """
        starts = dict.fromkeys(symbols, floor)
        if not symbols:
            return starts
        with self._connection() as conn:
            rows = conn.execute("""
                SELECT symbol, start_date, end_date, status FROM task_checkpoint
                WHERE symbol = ANY(%s) AND end_date >= %s
                ORDER BY symbol, start_date, end_date
                """, (symbols, floor)).fetchall()
        return _continuous_starts(symbols, floor, rows)

    # Full-market reads compete with the active collector for disk I/O.
    # Keep a finite limit while allowing cold reads to finish.
    def monitor_symbols(self) -> list[str]:
        """Read the monitor's listed universe with bounded, read-only queries."""
        with self._connection(connect_timeout=3, read_only=True) as conn:
            rows = conn.execute(
                "SELECT symbol FROM security WHERE status = 'listed' ORDER BY symbol"
            ).fetchall()
        return [row["symbol"] for row in rows]

    def monitor_progress(self, floor: date, end: date, optional_markets=()) -> dict[str, Any]:
        """Count the current listed universe, independently of the latest run.

        Visited means saved check windows cover the entire requested date range,
        even when those checks found errors. Verified uses exactly the collector's
        continuous verified-prefix rule, including pending-overlap truncation.
        A subset run's status and individual daily_bar rows prove neither count.
        """
        if end < floor:
            raise ValueError("end precedes start")
        optional = set(optional_markets)
        if not optional <= {"sh", "sz", "bj"}:
            raise ValueError("Unknown optional market")
        with self._connection(connect_timeout=3, read_only=True) as conn:
            symbols = [row["symbol"] for row in conn.execute(
                "SELECT symbol FROM security WHERE status = 'listed' ORDER BY symbol"
            ).fetchall()]
            rows = conn.execute("""
                SELECT c.symbol, c.start_date, c.end_date, c.status
                FROM task_checkpoint c JOIN security s ON s.symbol = c.symbol
                WHERE s.status = 'listed' AND c.end_date >= %s
                ORDER BY c.symbol, c.start_date, c.end_date
                """, (floor,)).fetchall()
        starts = _continuous_starts(symbols, floor, rows)
        # Locally ignore success/failure solely when measuring historical
        # traversal. No checkpoint is modified or promoted in the database.
        visited_starts = _continuous_starts(
            symbols, floor, [{**row, "status": "VERIFIED"} for row in rows],
        )
        verified = sum(starts[symbol] > end for symbol in symbols)
        counts = {"total": len(symbols),
                  "visited": sum(visited_starts[symbol] > end for symbol in symbols),
                  "verified": verified, "pending": len(symbols) - verified}
        if optional:
            optional_symbols = [symbol for symbol in symbols if symbol.split(".", 1)[0] in optional]
            optional_verified = sum(starts[symbol] > end for symbol in optional_symbols)
            counts.update(
                optional_markets=sorted(optional), optional_total=len(optional_symbols),
                optional_verified=optional_verified, optional_pending=len(optional_symbols) - optional_verified,
                required_total=len(symbols) - len(optional_symbols),
                required_verified=verified - optional_verified,
                required_pending=len(symbols) - len(optional_symbols) - (verified - optional_verified),
            )
        return counts

    def finish_run(self, run_id: str, status: str, summary: dict[str, Any]) -> None:
        with self._connection() as conn:
            updated = conn.execute("""
                UPDATE ingestion_run SET status = %s, summary = %s, finished_at = now()
                WHERE id = %s
                """, (status, Jsonb(_plain(summary)), run_id))
            if updated.rowcount != 1:
                raise ValueError(f"Unknown run: {run_id}")

    def get_summary(self, run_id: str) -> dict[str, Any]:
        with self._connection() as conn:
            run = conn.execute("SELECT * FROM ingestion_run WHERE id = %s", (run_id,)).fetchone()
            if run is None:
                raise ValueError(f"Unknown run: {run_id}")
            checkpoints = conn.execute("""
                SELECT symbol, start_date, end_date, status, verified_rows,
                       jsonb_array_length(expected_dates) AS expected_dates,
                       jsonb_array_length(checked_dates) AS checked_dates
                FROM task_checkpoint WHERE run_id = %s ORDER BY symbol, start_date
                """, (run_id,)).fetchall()
            issues = conn.execute("""
                SELECT symbol, trade_date, kind, severity, detail FROM data_issue
                WHERE run_id = %s AND resolved_at IS NULL ORDER BY symbol, trade_date, kind
                """, (run_id,)).fetchall()
            count = conn.execute("SELECT count(*) AS n FROM daily_bar WHERE verified_run = %s",
                                 (run_id,)).fetchone()["n"]
        return _plain({**run, "run_id": run_id, "checkpoints": checkpoints,
                       "issues": issues, "verified_rows": count})

    def latest_summary(self) -> dict[str, Any] | None:
        with self._connection() as conn:
            row = conn.execute("SELECT id FROM ingestion_run ORDER BY started_at DESC LIMIT 1").fetchone()
        return self.get_summary(str(row["id"])) if row else None
