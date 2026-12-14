"""Whole-window qfq publication, provider contracts, and transaction recovery."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
import json
import os
from types import SimpleNamespace
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

from stock_ingest import qfq
from stock_ingest.cli import failure_policy
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.providers import ProviderError
from stock_ingest.storage import Database
from stock_ingest.transport import SourceError
from stock_ingest.validation import verify


DAY, NEXT = date(2026, 6, 1), date(2026, 6, 2)
SYMBOL = "sh.600519"
SECURITY = Security(SYMBOL, "test")
CONFIG = SimpleNamespace(qfq_sources={"sh": ["tencent", "eastmoney"]}, source_attempts=2)


def bar(day=DAY, value="12"):
    price = Decimal(value)
    return Bar(day, price, price + 1, price - 1, price)


def batch(source, rows=None, start=DAY, end=DAY):
    rows = [bar()] if rows is None else rows
    metadata = qfq._metadata(source, [row.date for row in rows], start, end,
        price_basis_check="qfqday_array" if source == "tencent" else "request_fqt_1")
    metadata.update(requested_adjust="qfq", requested_fqt="1")
    return Batch(source, SYMBOL, rows, ["raw-" + source], metadata)


class MemoryDB:
    """Execute the production transaction path with rollback and SQL assertions."""
    def __init__(self):
        self.checkpoint, self.daily, self.suspended = None, {}, set()
        self.fail_insert = False
        self.suspension_queries = 0

    @contextmanager
    def _connection(self):
        before = deepcopy((self.checkpoint, self.daily))
        try:
            yield self
        except Exception:
            self.checkpoint, self.daily = before
            raise

    @contextmanager
    def cursor(self):
        yield self

    def executemany(self, statement, values):
        for value in values:
            self.execute(statement, value)

    def execute(self, statement, params=()):
        statement = " ".join(statement.split())
        rows = []
        if statement.startswith("SET "):
            pass
        elif statement.startswith("SELECT to_regclass"):
            rows = [{"name": "qfq_checkpoint"}]
        elif "FROM qfq_checkpoint WHERE symbol" in statement:
            if "AS report_summary" in statement and self.checkpoint:
                rows = [{"report_summary": qfq.qfq_report_summary(self.checkpoint["report"])}]
            else:
                assert "SELECT *" not in statement
                rows = ([{key: value for key, value in self.checkpoint.items() if key != "report"}]
                        if self.checkpoint else [])
        elif statement.startswith("SELECT symbol FROM security"):
            rows = [{"symbol": SYMBOL}]
        elif statement.startswith("SELECT DISTINCT i.trade_date"):
            self.suspension_queries += 1
            assert "c.status = 'VERIFIED'" in statement
            assert "i.kind = 'confirmed_suspension'" in statement
            assert "i.resolved_at IS NULL" in statement
            assert "c.checked_dates @>" in statement
            assert "pending.status = 'PENDING'" in statement
            assert "i.trade_date BETWEEN pending.start_date AND pending.end_date" in statement
            assert "NOT EXISTS (SELECT 1 FROM daily_bar" in statement
            rows = [{"trade_date": day} for day in self.suspended]
        elif statement.startswith("INSERT INTO qfq_checkpoint"):
            if self.checkpoint is None:
                self.checkpoint = dict(snapshot_id=None, published_start=None, published_end=None,
                                       published_run=None, verified_rows=0)
            self.checkpoint.update(dict(zip(
                ["symbol", "start_date", "end_date", "status", "run_id", "expected_dates", "checked_dates", "report", "report_summary"],
                [value.obj if hasattr(value, "obj") else value for value in params])))
        elif statement.startswith("DELETE FROM daily_bar_qfq"):
            self.daily = {}
        elif statement.startswith("INSERT INTO daily_bar_qfq"):
            if self.fail_insert:
                raise RuntimeError("injected insert failure after snapshot deletion")
            self.daily[params[1]] = dict(zip(
                ["symbol", "trade_date", "open", "high", "low", "close", "snapshot_id", "verified_run", "quality"],
                [value.obj if hasattr(value, "obj") else value for value in params]))
        elif statement.startswith("UPDATE qfq_checkpoint SET snapshot_id"):
            self.checkpoint.update(dict(zip(
                ["snapshot_id", "published_start", "published_end", "published_run", "verified_rows"], params[:5])))
        else:
            raise AssertionError(f"Unexpected SQL: {statement}")
        return SimpleNamespace(fetchone=lambda: deepcopy(rows[0]) if rows else None,
                               fetchall=lambda: deepcopy(rows))


def collect(db, rows=None, *, end=DAY, refresh=False, failures=None, mutations=None, calendar=None):
    calls = []
    rows = [bar()] if rows is None else rows

    def fetch(transport, provider, symbol, start, finish, attempts):
        calls.append((provider.source, start, finish))
        error = (failures or {}).get(provider.source)
        if error:
            return None, [{"error": str(error), "raw_ids": ["failed-raw"]}], error
        selected = rows.get(provider.source, []) if isinstance(rows, dict) else rows
        value = batch(provider.source, selected, start, finish)
        if mutations:
            mutations(value)
        return value, [], None

    result = qfq.collect_qfq_security(CONFIG, db, object(), SECURITY, calendar or [DAY, NEXT],
        DAY, end, "run", refresh=refresh, fetch_source=fetch, failure_policy=failure_policy)
    return result, calls


def test_same_cutoff_skips_but_new_cutoff_refreshes_all_historical_values():
    db = MemoryDB()
    first, _ = collect(db)
    snapshot = db.checkpoint["snapshot_id"]
    queries = db.suspension_queries
    again, calls = collect(db)
    assert first["status"] == "VERIFIED" and again["status"] == "SKIPPED" and not calls
    assert db.suspension_queries == queries  # Ordinary snapshots add no extra read.
    revised, calls = collect(db, [bar(value="6"), bar(NEXT, "7")], end=NEXT)
    assert revised["status"] == "VERIFIED" and len(calls) == 2
    assert all(start == DAY and end == NEXT for _, start, end in calls)
    assert db.daily[DAY]["close"] == 6 and db.daily[NEXT]["close"] == 7
    assert db.checkpoint["snapshot_id"] != snapshot
    assert len({row["snapshot_id"] for row in db.daily.values()}) == 1


def test_partial_response_preserves_entire_old_snapshot_and_marks_pending():
    db = MemoryDB()
    collect(db)
    before = deepcopy(db.daily)
    result, _ = collect(db, {"tencent": [bar(value="6")], "eastmoney": [bar(value="6"), bar(NEXT)]}, end=NEXT)
    assert result["status"] == "PENDING" and result["verified_rows"] == 0
    assert db.daily == before and db.checkpoint["published_end"] == DAY
    assert db.checkpoint["end_date"] == NEXT and db.checkpoint["status"] == "PENDING"
    progress = qfq.qfq_progress(db, [SYMBOL], DAY, NEXT)
    assert progress["complete_symbols"] == 0 and progress["pending_symbols"] == [SYMBOL]
    assert progress["stale_symbols"] == [SYMBOL] and progress["visited_count"] == 1


def test_transaction_rolls_back_delete_rows_and_checkpoint_on_insert_failure():
    db = MemoryDB()
    collect(db)
    before = deepcopy((db.checkpoint, db.daily))
    db.fail_insert = True
    with pytest.raises(RuntimeError, match="injected"):
        collect(db, [bar(value="6"), bar(NEXT)], end=NEXT)
    assert (db.checkpoint, db.daily) == before


@pytest.mark.parametrize("change", [
    lambda b: b.metadata.update(adjustment="unadjusted"),
    lambda b: b.metadata.update(source_family="same_upstream"),
    lambda b: b.metadata.update(requested_adjust="", requested_fqt="0"),
    lambda b: b.metadata.update(possible_window_truncation=True),
    lambda b: b.raw_ids.clear(),
])
def test_raw_wrong_basis_or_unarchived_observation_never_publishes(change):
    db = MemoryDB()
    result, _ = collect(db, mutations=change)
    assert result["status"] == "PENDING" and not db.daily
    assert any(issue["kind"] == "invalid_source_contract" for issue in result["report"]["issues"])


def test_missing_rows_need_explicit_current_raw_suspension_evidence():
    db = MemoryDB()
    missing, _ = collect(db, [])
    assert missing["status"] == "PENDING"
    db.suspended.add(DAY)
    suspended, _ = collect(db, [])
    assert suspended["status"] == "VERIFIED" and suspended["checked_sessions"] == 1
    assert not db.daily and suspended["report"]["confirmed_suspensions"] == [str(DAY)]
    conflict, _ = collect(db, refresh=True)
    assert conflict["status"] == "PENDING"


def test_same_cutoff_does_not_skip_when_raw_suspension_witness_was_invalidated():
    db = MemoryDB()
    db.suspended.add(DAY)
    first, _ = collect(db, [])
    assert first["status"] == "VERIFIED"
    still_valid, calls = collect(db, [])
    assert still_valid["status"] == "SKIPPED" and not calls
    db.suspended.clear()
    invalidated, calls = collect(db, [])
    assert len(calls) == 2 and invalidated["status"] == "PENDING"
    assert db.checkpoint["status"] == "PENDING"


def test_negative_qfq_values_are_allowed_but_bad_ohlc_is_not():
    db = MemoryDB()
    result, _ = collect(db, [bar(value="-2")])
    assert result["status"] == "VERIFIED" and db.daily[DAY]["close"] == -2
    invalid = Bar(DAY, Decimal("1"), Decimal("0"), Decimal("-1"), Decimal("1"))
    result, _ = collect(db, [invalid], refresh=True)
    assert result["status"] == "PENDING" and db.daily[DAY]["close"] == -2


def test_changed_listing_scope_rechecks_same_end():
    row = {"status": "VERIFIED", "start_date": DAY, "published_start": DAY, "end_date": NEXT,
           "published_end": NEXT, "snapshot_id": "snapshot", "expected_dates": [str(DAY), str(NEXT)],
           "checked_dates": [str(DAY), str(NEXT)]}
    assert not qfq._is_current(row, DAY, NEXT, [NEXT])
    assert qfq._expected(Security(SYMBOL, "test", listed_date=NEXT), [DAY, NEXT], DAY, NEXT) == [NEXT]
    assert qfq._expected(Security(SYMBOL, "test", delisted_date=NEXT), [DAY, NEXT], DAY, NEXT) == [DAY]


@pytest.mark.parametrize("status,reason", [(403, "source_access_denied"), (429, "source_rate_limited")])
def test_access_denial_or_rate_limit_is_source_scoped_and_other_source_is_attempted(status, reason):
    result, calls = collect(MemoryDB(), failures={"tencent": SourceError("stop", http_status=status)})
    assert len(calls) == 2 and result["status"] == "PENDING"
    assert result["stop_policy"] is None
    assert result["failure_details"][0]["stop_reason"] == reason
    assert result["failure_details"][0]["failure_scope"] == "source"
    assert result["source_failures"] == 1


def test_transient_failure_preserves_old_snapshot_and_exposes_retry_policy():
    db = MemoryDB()
    collect(db)
    before = deepcopy(db.daily)
    result, calls = collect(db, end=NEXT, failures={"eastmoney": SourceError("timeout")})
    assert len(calls) == 2 and result["retryable"] and result["transient_source_failures"] == 1
    assert result["stop_policy"] is None and db.daily == before
    assert db.checkpoint["report"]["attempt_failures"]


def test_transient_failure_does_not_mask_permanent_failure_or_bad_peer_contract():
    result, _ = collect(MemoryDB(), failures={
        "tencent": SourceError("timeout"), "eastmoney": ProviderError("malformed")})
    assert not result["retryable"] and result["permanent_source_failures"] == 1
    result, _ = collect(MemoryDB(), failures={"tencent": SourceError("timeout")},
                        mutations=lambda b: b.metadata.update(adjustment="unadjusted"))
    assert not result["retryable"]


def test_optional_market_does_not_defer_local_io_or_archive_failure(monkeypatch):
    monkeypatch.setattr(CONFIG, "optional_markets", ["sh"], raising=False)
    with pytest.raises(OSError, match="archive denied"):
        collect(MemoryDB(), failures={"tencent": OSError("archive denied")})
    with pytest.raises(ValueError, match="hash mismatch"):
        collect(MemoryDB(), failures={"tencent": ValueError("hash mismatch")})


def tencent_payload(rows=None, series="qfqday"):
    return {"code": 0, "data": {"sh600519": {series: rows if rows is not None else [[str(DAY), "12", "12", "13", "11"]]}}}


def test_tencent_day_series_requires_explicit_qfq_request_and_records_conflict_arbitration():
    payload = tencent_payload(series="day")
    with pytest.raises(ProviderError, match="explicit"):
        qfq.parse_tencent_qfq(payload, SYMBOL, DAY, DAY, ["raw"], requested_adjust="")
    received = qfq.parse_tencent_qfq(payload, SYMBOL, DAY, DAY, ["raw"], requested_adjust="qfq")
    assert received.metadata["response_series"] == "day"
    assert received.metadata["price_basis_check"] == "explicit_qfq_request_day_response"
    good = qfq._validate(SECURITY, [received, batch("eastmoney")], [DAY], DAY, DAY, set())
    assert len(good[0]) == 1 and not good[2]
    conflict = qfq._validate(SECURITY, [received, batch("eastmoney", [bar(value="6")])], [DAY], DAY, DAY, set())
    assert len(conflict[0]) == 1 and conflict[0][0].close == Decimal("12")
    assert any(issue["kind"] == "price_conflict_adjudicated"
               and issue["detail"]["arbitration_level"] == "tencent_fallback" for issue in conflict[2])
    payload["data"]["sh600519"]["hfqday"] = payload["data"]["sh600519"]["day"]
    with pytest.raises(ProviderError, match="compatible"):
        qfq.parse_tencent_qfq(payload, SYMBOL, DAY, DAY, ["raw"], requested_adjust="qfq")


def test_provider_requests_are_explicit_and_tencent_chunks_without_truncating():
    calls = []
    end = DAY + timedelta(days=1200)

    def get(url, params, headers):
        calls.append((url, params))
        if "param" in params:
            _, _, start, finish, count, adjustment = params["param"].split(",")
            assert adjustment == "qfq" and count == "640"
            assert (date.fromisoformat(finish) - date.fromisoformat(start)).days <= 599
            return json.dumps(tencent_payload([[start, "12", "12", "13", "11"]])).encode(), "raw" + str(len(calls))
        assert params["fqt"] == "1"
        return json.dumps({"rc": 0, "data": {"code": "600519", "market": 1, "klines": []}}).encode(), "raw-em"

    transport = SimpleNamespace(get=get)
    received = qfq.TencentQfqProvider(transport).fetch(SYMBOL, DAY, end)
    assert len(calls) == 3 and len(received.raw_ids) == 3
    assert received.metadata["requested_start"] == str(DAY) and received.metadata["requested_end"] == str(end)
    windows = [params["param"].split(",")[2:4] for _, params in calls]
    assert windows[0][0] == str(DAY) and windows[-1][1] == str(end)
    for previous, following in zip(windows, windows[1:]):
        assert date.fromisoformat(previous[1]) + timedelta(days=1) == date.fromisoformat(following[0])
    qfq.EastMoneyQfqProvider(transport).fetch(SYMBOL, DAY, end)


def test_eastmoney_rejects_raw_request_or_contradicting_response():
    payload = {"rc": 0, "data": {"code": "600519", "market": 1, "klines": []}}
    with pytest.raises(ProviderError, match="explicit"):
        qfq.parse_eastmoney_qfq(payload, SYMBOL, DAY, DAY, ["raw"], requested_fqt="0")
    payload["data"]["fqt"] = "0"
    with pytest.raises(ProviderError, match="contradicts"):
        qfq.parse_eastmoney_qfq(payload, SYMBOL, DAY, DAY, ["raw"], requested_fqt="1")


@pytest.mark.skipif(not os.environ.get("STOCK_INGEST_TEST_DSN"), reason="Set isolated test database DSN")
def test_postgres_whole_snapshot_failure_and_transaction_rollback():
    dsn = os.environ["STOCK_INGEST_TEST_DSN"]
    schema = "test_qfq_" + uuid4().hex
    db = Database(dsn, schema=schema)
    try:
        db.init_schema()
        qfq.init_qfq_schema(db)
        db.upsert_securities([SECURITY])
        run = db.start_run(DAY, NEXT, [SYMBOL], {"test": "qfq"})
        first = [batch(source) for source in sorted(qfq.QFQ_SOURCES)]
        qfq._save_snapshot(db, SECURITY, first, [DAY], DAY, DAY, run, [])
        with db._connection() as conn:
            old = conn.execute("SELECT * FROM daily_bar_qfq").fetchall()
            current = conn.execute("SELECT * FROM daily_bar_qfq_current").fetchall()
            assert len(current) == 1 and current[0]["snapshot_end"] == DAY
        partial = [batch("tencent", [bar(value="6")], end=NEXT),
                   batch("eastmoney", [bar(value="6"), bar(NEXT)], end=NEXT)]
        report = qfq._save_snapshot(db, SECURITY, partial, [DAY, NEXT], DAY, NEXT, run, [])
        assert report["status"] == "PENDING"
        with db._connection() as conn:
            assert conn.execute("SELECT * FROM daily_bar_qfq").fetchall() == old
            assert conn.execute("SELECT * FROM daily_bar_qfq_current").fetchall() == []
            conn.execute("ALTER TABLE daily_bar_qfq ADD CONSTRAINT reject_replacement CHECK (close > 10)")
        complete = [batch(source, [bar(value="6"), bar(NEXT)], end=NEXT) for source in sorted(qfq.QFQ_SOURCES)]
        with pytest.raises(psycopg.errors.CheckViolation):
            qfq._save_snapshot(db, SECURITY, complete, [DAY, NEXT], DAY, NEXT, run, [])
        with db._connection() as conn:
            assert conn.execute("SELECT * FROM daily_bar_qfq").fetchall() == old
            checkpoint = conn.execute("SELECT * FROM qfq_checkpoint").fetchone()
            assert checkpoint["status"] == "PENDING" and checkpoint["published_end"] == DAY
            assert conn.execute("SELECT * FROM daily_bar_qfq_current").fetchall() == []
            conn.execute("ALTER TABLE daily_bar_qfq DROP CONSTRAINT reject_replacement")
        report = qfq._save_snapshot(db, SECURITY, complete, [DAY, NEXT], DAY, NEXT, run, [])
        assert report["status"] == "VERIFIED"
        with db._connection() as conn:
            current = conn.execute("SELECT * FROM daily_bar_qfq_current ORDER BY trade_date").fetchall()
            assert len(current) == 2 and current[0]["close"] == 6
            assert {row["snapshot_end"] for row in current} == {NEXT}
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.mark.skipif(not os.environ.get("STOCK_INGEST_TEST_DSN"), reason="Set isolated test database DSN")
def test_postgres_old_suspension_cannot_override_pending_overlap_or_resolved_issue():
    dsn = os.environ["STOCK_INGEST_TEST_DSN"]
    schema = "test_qfq_" + uuid4().hex
    db = Database(dsn, schema=schema)
    try:
        db.init_schema()
        qfq.init_qfq_schema(db)
        db.upsert_securities([SECURITY])
        first_run = db.start_run(DAY, DAY, [SYMBOL], {"test": "old_suspension"})
        second_run = db.start_run(DAY, NEXT, [SYMBOL], {"test": "later_raw_conflict"})
        suspended_bar = Bar(DAY, Decimal("12"), Decimal("12"), Decimal("12"), Decimal("12"),
                            Decimal("0"), Decimal("0"), False)
        raw_left = Batch("baostock", SYMBOL, [suspended_bar], ["raw-suspended"], {"adjustment": "unadjusted"})
        raw_empty = Batch("tencent", SYMBOL, [], ["raw-empty"], {"adjustment": "unadjusted"})
        initial = verify(SECURITY, raw_left, raw_empty, [DAY], DAY, DAY)
        db.save_result(first_run, SYMBOL, raw_left, raw_empty, initial, DAY, DAY)
        empty_qfq = [batch(source, []) for source in sorted(qfq.QFQ_SOURCES)]
        initial_qfq = qfq._save_snapshot(db, SECURITY, empty_qfq, [DAY], DAY, DAY, first_run, [])
        assert initial_qfq["status"] == "VERIFIED"

        traded_bar = Bar(DAY, Decimal("12"), Decimal("13"), Decimal("11"), Decimal("12"),
                         Decimal("100"), Decimal("1200"), True)
        raw_traded = Batch("tencent", SYMBOL, [traded_bar], ["raw-traded"], {"adjustment": "unadjusted"})
        conflict = verify(SECURITY, raw_left, raw_traded, [DAY, NEXT], DAY, NEXT)
        assert any(issue.kind == "trade_status_conflict" for issue in conflict.issues)
        db.save_result(second_run, SYMBOL, raw_left, raw_traded, conflict, DAY, NEXT)
        with db._connection() as conn:
            # The current raw writer invalidates overlaps. Recreate a legacy
            # or resumed checkpoint where the older VERIFIED row survived, so
            # qfq's own evidence query must still reject that stale proof.
            conn.execute("UPDATE task_checkpoint SET status='VERIFIED' WHERE start_date=%s AND end_date=%s",
                         (DAY, DAY))
            assert conn.execute("SELECT resolved_at FROM data_issue WHERE kind='confirmed_suspension'").fetchone()["resolved_at"] is None
            assert not qfq._suspensions(conn, SYMBOL, DAY, DAY)
        pending = qfq._save_snapshot(db, SECURITY, empty_qfq, [DAY], DAY, DAY, second_run, [])
        assert pending["status"] == "PENDING" and not pending["confirmed_suspensions"]

        with db._connection() as conn:
            # Even without a PENDING overlap, an explicitly resolved info
            # issue is no longer an active suspension witness.
            conn.execute("DELETE FROM task_checkpoint WHERE status='PENDING'")
            conn.execute("UPDATE data_issue SET resolved_at=now() WHERE kind='confirmed_suspension'")
            assert not qfq._suspensions(conn, SYMBOL, DAY, DAY)
        pending = qfq._save_snapshot(db, SECURITY, empty_qfq, [DAY], DAY, DAY, second_run, [])
        assert pending["status"] == "PENDING" and not pending["confirmed_suspensions"]
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
