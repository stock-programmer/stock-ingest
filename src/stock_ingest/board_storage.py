"""Source-isolated sector indices, prices and observed member snapshots.

Member history describes when the collector observed a complete constituent
list. It does not claim an exchange/provider's effective inclusion or removal
date. An empty or interrupted download must never replace a published list.
"""
from __future__ import annotations

import hashlib
import json
import re
import threading
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Iterator

import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb

from .board_validation import quality_from_observations, verify_sector_bars


_DDL = """
CREATE TABLE IF NOT EXISTS sector_index (
    source TEXT NOT NULL CHECK (length(source) > 0),
    board_type TEXT NOT NULL CHECK (length(board_type) > 0),
    code TEXT NOT NULL CHECK (length(code) > 0),
    name TEXT NOT NULL CHECK (length(name) > 0),
    raw_ids JSONB NOT NULL CHECK (jsonb_typeof(raw_ids) = 'array'),
    first_observed_at TIMESTAMPTZ NOT NULL,
    last_observed_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, board_type, code)
);
CREATE TABLE IF NOT EXISTS sector_daily_bar (
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    trade_date DATE NOT NULL,
    open NUMERIC, high NUMERIC,
    low NUMERIC, close NUMERIC NOT NULL,
    volume NUMERIC, amount NUMERIC,
    raw_ids JSONB NOT NULL CHECK (jsonb_typeof(raw_ids) = 'array'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, board_type, code, trade_date),
    FOREIGN KEY (source, board_type, code)
        REFERENCES sector_index(source, board_type, code),
    CHECK (low > 0 AND low <= open AND low <= close AND high >= open AND high >= close),
    CHECK (volume IS NULL OR volume >= 0),
    CHECK (amount IS NULL OR amount >= 0)
);
ALTER TABLE sector_daily_bar ADD COLUMN IF NOT EXISTS quality JSONB NOT NULL
    DEFAULT '{"status":"single_source","close_status":"single_source","legacy":true}'::jsonb;
ALTER TABLE sector_daily_bar
    ALTER COLUMN open DROP NOT NULL,
    ALTER COLUMN high DROP NOT NULL,
    ALTER COLUMN low DROP NOT NULL;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'sector_daily_bar'::regclass
                     AND conname = 'sector_daily_bar_price_fields_check') THEN
        ALTER TABLE sector_daily_bar ADD CONSTRAINT sector_daily_bar_price_fields_check CHECK (
            close > 0 AND close::text NOT IN ('NaN', 'Infinity', '-Infinity')
            AND ((open IS NULL AND high IS NULL AND low IS NULL)
                 OR (open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL
                     AND open::text NOT IN ('NaN', 'Infinity', '-Infinity')
                     AND high::text NOT IN ('NaN', 'Infinity', '-Infinity')
                     AND low::text NOT IN ('NaN', 'Infinity', '-Infinity')
                     AND low > 0 AND low <= open AND low <= close AND high >= open AND high >= close))
        );
    END IF;
END $$;
UPDATE sector_daily_bar SET quality = quality || jsonb_build_object(
    'price_fields', CASE WHEN open IS NULL THEN '["close"]'::jsonb
                        ELSE '["open","high","low","close"]'::jsonb END,
    'close_only', open IS NULL)
WHERE NOT (quality ? 'price_fields') OR NOT (quality ? 'close_only');
CREATE TABLE IF NOT EXISTS sector_bar_observation (
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    trade_date DATE NOT NULL, channel TEXT NOT NULL, observation_hash TEXT NOT NULL,
    observation JSONB NOT NULL CHECK (jsonb_typeof(observation) = 'object'),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, board_type, code, trade_date, channel, observation_hash),
    FOREIGN KEY (source, board_type, code) REFERENCES sector_index(source, board_type, code)
);
CREATE TABLE IF NOT EXISTS sector_bar_window (
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    requested_start DATE NOT NULL, requested_end DATE NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, board_type, code, requested_start, requested_end),
    FOREIGN KEY (source, board_type, code)
        REFERENCES sector_index(source, board_type, code),
    CHECK (requested_end >= requested_start)
);
CREATE TABLE IF NOT EXISTS sector_member_snapshot (
    snapshot_id UUID PRIMARY KEY,
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    content_hash TEXT NOT NULL CHECK (length(content_hash) = 64),
    member_count INTEGER NOT NULL CHECK (member_count > 0),
    raw_ids JSONB NOT NULL CHECK (jsonb_typeof(raw_ids) = 'array'),
    history_basis TEXT NOT NULL DEFAULT 'observation_time'
        CHECK (history_basis = 'observation_time'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, board_type, code, observed_at),
    FOREIGN KEY (source, board_type, code)
        REFERENCES sector_index(source, board_type, code)
);
CREATE INDEX IF NOT EXISTS sector_member_observed_lookup
    ON sector_member_snapshot (source, board_type, code, observed_at DESC);
CREATE TABLE IF NOT EXISTS sector_member (
    snapshot_id UUID NOT NULL REFERENCES sector_member_snapshot(snapshot_id),
    symbol TEXT NOT NULL CHECK (symbol ~ '^(sh|sz|bj)\\.[0-9]{6}$'),
    name TEXT NOT NULL CHECK (length(name) > 0),
    PRIMARY KEY (snapshot_id, symbol)
);
CREATE TABLE IF NOT EXISTS sector_sync_state (
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    dataset TEXT NOT NULL CHECK (length(dataset) > 0),
    status TEXT NOT NULL CHECK (length(status) > 0),
    details JSONB NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    last_success_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, board_type, code, dataset)
);
CREATE TABLE IF NOT EXISTS sector_sync_run (
    id UUID PRIMARY KEY,
    source TEXT NOT NULL, board_type TEXT NOT NULL, code TEXT NOT NULL,
    dataset TEXT NOT NULL, status TEXT NOT NULL, details JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS sector_sync_run_lookup
    ON sector_sync_run (source, board_type, code, recorded_at DESC);
"""


def _text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")
    return value.strip()


def _key(board: dict) -> tuple[str, str, str]:
    return tuple(_text(board.get(field), field) for field in ("source", "board_type", "code"))


def _observed_at(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("observed_at must be a timezone-aware observation timestamp")
    return value.astimezone(timezone.utc)


def _raw_ids(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)) or not value:
        raise ValueError("raw_ids must contain source archive evidence")
    return sorted({_text(item, "raw_id") for item in value})


def _day(value: Any, label: str) -> date:
    if not isinstance(value, date) or isinstance(value, datetime):
        raise ValueError(f"{label} must be a date")
    return value


def _number(value: Any, label: str, *, optional: bool = False) -> Decimal | None:
    if value is None and optional:
        return None
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"{label} must be a finite Decimal")
    if value < 0 or (not optional and value == 0):
        raise ValueError(f"{label} must be {'nonnegative' if optional else 'positive'}")
    return value


def _json_default(value: Any) -> str:
    if isinstance(value, (date, datetime, Decimal, uuid.UUID)):
        return str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


class BoardDatabase:
    """Serialize operations on one connection, with a transaction per operation."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        self.dsn = dsn
        self.schema = schema
        self._connection_lock = threading.RLock()
        self._shared_connection: psycopg.Connection | None = None

    def close(self) -> None:
        """Release the connection; a later operation may establish a new one."""
        with self._connection_lock:
            conn, self._shared_connection = self._shared_connection, None
            if conn is not None:
                conn.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            # Also tolerate partially initialized objects during shutdown.
            pass

    def _open_connection(self, *, row_factory=dict_row) -> psycopg.Connection:
        """Retry only establishment, before any SQL or lock has been attempted."""
        options = {"row_factory": row_factory, "connect_timeout": 30, "autocommit": True}
        try:
            return psycopg.connect(self.dsn, **options)
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            state = exc.sqlstate
            if state and not state.startswith("08") and state not in {"57P01", "57P02", "57P03"}:
                raise
        # This second attempt is final. Never wrap a transaction or a caller's
        # work in this retry: a failed commit/lock result may be ambiguous.
        return psycopg.connect(self.dsn, **options)

    @contextmanager
    def _connection(self) -> Iterator[psycopg.Connection]:
        with self._connection_lock:
            conn = self._shared_connection
            if conn is not None and (conn.closed or conn.broken):
                self.close()
                conn = None
            if conn is None:
                conn = self._open_connection()
                self._shared_connection = conn
            try:
                # Autocommit keeps the connection idle between operations,
                # including while the collector makes external HTTP requests.
                with conn.transaction():
                    conn.execute(sql.SQL("SET LOCAL search_path TO {}")
                                 .format(sql.Identifier(self.schema)))
                    yield conn
            except BaseException:
                # Discard failed sessions, including errors during commit.
                # Preserve the original error if closing also fails.
                try:
                    self.close()
                except Exception:
                    pass
                raise

    def init_schema(self) -> None:
        with self._connection() as conn:
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self.schema)))
            conn.execute(_DDL)

    @contextmanager
    def advisory_lock(self, key: str = "sector-sync") -> Iterator[None]:
        """Cross-process session lock; connection closure also releases it."""
        digest = hashlib.sha256(f"{self.schema}:{key}".encode()).digest()[:8]
        lock_id = int.from_bytes(digest, "big", signed=True)
        # A dedicated autocommit session holds the lock across source requests
        # without holding a data transaction or blocking our shared connection.
        with self._open_connection(row_factory=tuple_row) as conn:
            if not conn.execute("SELECT pg_try_advisory_lock(%s)", (lock_id,)).fetchone()[0]:
                raise RuntimeError("Another sector synchronization is already running")
            try:
                yield
            finally:
                conn.execute("SELECT pg_advisory_unlock(%s)", (lock_id,))

    def upsert_catalog(self, boards: list[dict], observed_at: datetime) -> int:
        """Only update observed rows; missing categories/rows are never deleted."""
        stamp = _observed_at(observed_at)
        values = []
        seen = set()
        for board in boards:
            identity = _key(board)
            if identity in seen:
                raise ValueError("Duplicate board in catalog")
            seen.add(identity)
            values.append((*identity, _text(board.get("name"), "name"),
                           Jsonb(_raw_ids(board.get("raw_ids"))), stamp, stamp))
        with self._connection() as conn, conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO sector_index
                    (source, board_type, code, name, raw_ids, first_observed_at, last_observed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source, board_type, code) DO UPDATE SET
                    name = CASE WHEN EXCLUDED.last_observed_at >= sector_index.last_observed_at
                                THEN EXCLUDED.name ELSE sector_index.name END,
                    raw_ids = CASE WHEN EXCLUDED.last_observed_at >= sector_index.last_observed_at
                                THEN EXCLUDED.raw_ids ELSE sector_index.raw_ids END,
                    first_observed_at = LEAST(sector_index.first_observed_at, EXCLUDED.first_observed_at),
                    last_observed_at = GREATEST(sector_index.last_observed_at, EXCLUDED.last_observed_at),
                    updated_at = now()
                """, values)
        return len(values)

    def list_boards(self, source: str | None = None,
                    board_types: list[str] | None = None) -> list[dict]:
        conditions, params = [], []
        if source is not None:
            conditions.append(sql.SQL("source = %s"))
            params.append(source)
        if board_types is not None:
            conditions.append(sql.SQL("board_type = ANY(%s)"))
            params.append(list(board_types))
        query = sql.SQL("SELECT * FROM sector_index")
        if conditions:
            query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(conditions)
        query += sql.SQL(" ORDER BY source, board_type, code")
        with self._connection() as conn:
            return conn.execute(query, params).fetchall()

    def latest_bar_date(self, board: dict) -> date | None:
        with self._connection() as conn:
            return conn.execute("""
                SELECT max(trade_date) AS latest FROM sector_daily_bar
                WHERE source = %s AND board_type = %s AND code = %s
                """, _key(board)).fetchone()["latest"]

    def bar_windows(self, board: dict) -> list[dict]:
        """Nonempty completed fetch windows; callers must still retry gaps."""
        with self._connection() as conn:
            return conn.execute("""
                SELECT requested_start, requested_end, row_count FROM sector_bar_window
                WHERE source = %s AND board_type = %s AND code = %s
                ORDER BY requested_start, requested_end
                """, _key(board)).fetchall()

    def save_bars(self, board: dict, bars: list[dict], requested_start: date,
                  requested_end: date) -> int:
        """Publish validated complete-response bars and the fetch window together.

        The caller validates response completeness (including pagination). A
        window records a completed nonempty fetch, not independently verified
        trading-calendar coverage. Empty responses never advance a checkpoint.
        """
        identity = _key(board)
        start, end = _day(requested_start, "requested_start"), _day(requested_end, "requested_end")
        if end < start:
            raise ValueError("requested_end must not precede requested_start")
        if not bars:
            raise ValueError("Empty bars cannot publish a completed window")
        values, observation_values, seen = [], [], set()
        for bar in bars:
            day = _day(bar.get("trade_date"), "trade_date")
            if not start <= day <= end:
                raise ValueError("Bar date lies outside the requested window")
            if day in seen:
                raise ValueError("Duplicate bar date")
            seen.add(day)
            supplied = [bar.get(field) is not None for field in ("open", "high", "low")]
            if any(supplied) and not all(supplied):
                raise ValueError("Sector OHLC must be complete or absent")
            close = _number(bar.get("close"), "close")
            prices = ([_number(bar.get(field), field) for field in ("open", "high", "low")]
                      if all(supplied) else [None, None, None]) + [close]
            opening, high, low, close = prices
            if all(supplied) and (low > min(opening, close) or high < max(opening, close)):
                raise ValueError("Invalid OHLC ordering")
            raw_ids = _raw_ids(bar.get("raw_ids"))
            if "quality" not in bar and "observations" not in bar:
                bar = verify_sector_bars(board, [bar], primary_channel=identity[0])[0]
            observations = bar.get("observations")
            quality = quality_from_observations(board, bar, observations)
            if bar.get("quality") != quality:
                raise ValueError("Sector quality does not match channel evidence")
            for observation in observations:
                payload = json.loads(json.dumps(observation, default=_json_default))
                digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False,
                                                   separators=(",", ":")).encode()).hexdigest()
                observation_values.append((*identity, day, observation["channel"], digest, Jsonb(payload)))
            values.append((*identity, day, *prices,
                           _number(bar.get("volume"), "volume", optional=True),
                           _number(bar.get("amount"), "amount", optional=True),
                           Jsonb(raw_ids), Jsonb(quality)))
        with self._connection() as conn, conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO sector_bar_observation
                    (source, board_type, code, trade_date, channel, observation_hash, observation)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """, observation_values)
            cur.executemany("""
                INSERT INTO sector_daily_bar
                    (source, board_type, code, trade_date, open, high, low, close, volume, amount, raw_ids, quality)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source, board_type, code, trade_date) DO UPDATE SET
                    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
                    close = EXCLUDED.close, volume = EXCLUDED.volume, amount = EXCLUDED.amount,
                    raw_ids = EXCLUDED.raw_ids, quality = EXCLUDED.quality, updated_at = now()
                """, values)
            cur.execute("""
                INSERT INTO sector_bar_window
                    (source, board_type, code, requested_start, requested_end, row_count)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (source, board_type, code, requested_start, requested_end) DO UPDATE SET
                    row_count = EXCLUDED.row_count, updated_at = now()
                """, (*identity, start, end, len(values)))
        return len(values)

    def save_members(self, board: dict, members: list[dict], observed_at: datetime,
                     raw_ids: list[str]) -> str:
        """Atomically publish one complete nonempty observation, replay-safe.

        Reusing an observation timestamp is permitted only for identical
        content. Different observations on the same day retain their own lists.
        The caller is responsible for completing every source page first.
        """
        identity, stamp = _key(board), _observed_at(observed_at)
        evidence = _raw_ids(raw_ids)
        if not members:
            raise ValueError("Empty member list cannot replace a complete snapshot")
        content, seen = [], set()
        for member in members:
            symbol = _text(member.get("symbol"), "symbol")
            if not re.fullmatch(r"(sh|sz|bj)\.[0-9]{6}", symbol):
                raise ValueError("Invalid member symbol")
            if symbol in seen:
                raise ValueError("Duplicate member symbol")
            seen.add(symbol)
            content.append({"symbol": symbol, "name": _text(member.get("name"), "name")})
        content.sort(key=lambda row: row["symbol"])
        digest = hashlib.sha256(json.dumps(content, sort_keys=True, ensure_ascii=False,
                                           separators=(",", ":")).encode()).hexdigest()
        snapshot_id = uuid.uuid4()
        with self._connection() as conn:
            published = conn.execute("""
                INSERT INTO sector_member_snapshot
                    (snapshot_id, source, board_type, code, observed_at, content_hash, member_count, raw_ids)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source, board_type, code, observed_at) DO NOTHING
                RETURNING snapshot_id
                """, (snapshot_id, *identity, stamp, digest, len(content), Jsonb(evidence))).fetchone()
            if published is None:
                previous = conn.execute("""
                    SELECT snapshot_id, content_hash FROM sector_member_snapshot
                    WHERE source = %s AND board_type = %s AND code = %s AND observed_at = %s
                    """, (*identity, stamp)).fetchone()
                if previous["content_hash"] != digest:
                    raise ValueError("Observation timestamp already contains different members")
                return str(previous["snapshot_id"])
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO sector_member (snapshot_id, symbol, name) VALUES (%s, %s, %s)
                    """, [(snapshot_id, row["symbol"], row["name"]) for row in content])
        return str(snapshot_id)

    def observed_members(self, board: dict, observed_at: datetime | None = None) -> dict | None:
        """Latest collected list at/before the observation cutoff, never effective membership."""
        identity = _key(board)
        cutoff = _observed_at(observed_at) if observed_at is not None else None
        with self._connection() as conn:
            snapshot = conn.execute("""
                SELECT * FROM sector_member_snapshot
                WHERE source = %s AND board_type = %s AND code = %s
                    AND (%s::timestamptz IS NULL OR observed_at <= %s)
                ORDER BY observed_at DESC LIMIT 1
                """, (*identity, cutoff, cutoff)).fetchone()
            if snapshot is None:
                return None
            snapshot["members"] = conn.execute("""
                SELECT symbol, name FROM sector_member WHERE snapshot_id = %s ORDER BY symbol
                """, (snapshot["snapshot_id"],)).fetchall()
            snapshot["snapshot_id"] = str(snapshot["snapshot_id"])
            return snapshot

    def record_status(self, board: dict, dataset: str, status: str, details: dict) -> str:
        """Record both retry-visible current state and an append-only event."""
        identity = _key(board)
        dataset, status = _text(dataset, "dataset"), _text(status, "status").upper()
        if not isinstance(details, dict):
            raise ValueError("details must be a dict")
        payload = Jsonb(json.loads(json.dumps(details, default=_json_default, ensure_ascii=False)))
        run_id = uuid.uuid4()
        with self._connection() as conn:
            conn.execute("""
                INSERT INTO sector_sync_run (id, source, board_type, code, dataset, status, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (run_id, *identity, dataset, status, payload))
            conn.execute("""
                INSERT INTO sector_sync_state
                    (source, board_type, code, dataset, status, details, last_success_at)
                VALUES (%s, %s, %s, %s, %s, %s, CASE WHEN %s = 'SUCCESS' THEN now() END)
                ON CONFLICT (source, board_type, code, dataset) DO UPDATE SET
                    status = EXCLUDED.status, details = EXCLUDED.details,
                    attempts = sector_sync_state.attempts + 1,
                    last_success_at = COALESCE(EXCLUDED.last_success_at, sector_sync_state.last_success_at),
                    updated_at = now()
                """, (*identity, dataset, status, payload, status))
        return str(run_id)

    def status(self, board: dict, dataset: str) -> dict | None:
        with self._connection() as conn:
            return conn.execute("""
                SELECT * FROM sector_sync_state
                WHERE source = %s AND board_type = %s AND code = %s AND dataset = %s
                """, (*_key(board), dataset)).fetchone()

    def summary(self) -> dict:
        with self._connection() as conn:
            result = conn.execute("""
                SELECT (SELECT count(*) FROM sector_index) AS boards,
                       (SELECT count(*) FROM sector_daily_bar) AS bar_rows,
                       (SELECT count(*) FROM sector_member_snapshot) AS member_snapshots,
                       (SELECT count(*) FROM sector_member) AS member_rows,
                       (SELECT max(trade_date) FROM sector_daily_bar) AS latest_trade_date,
                       (SELECT max(observed_at) FROM sector_member_snapshot) AS latest_member_observed_at
                """).fetchone()
            result["by_source"] = conn.execute("""
                SELECT source, board_type, count(*) AS boards FROM sector_index
                GROUP BY source, board_type ORDER BY source, board_type
                """).fetchall()
            result["failed_tasks"] = conn.execute("""
                SELECT source, board_type, code, dataset, status, details, updated_at
                FROM sector_sync_state WHERE status IN ('FAILED', 'ERROR', 'EMPTY', 'PARTIAL')
                ORDER BY source, board_type, code, dataset
                """).fetchall()
        return result
