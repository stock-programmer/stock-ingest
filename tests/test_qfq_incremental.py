"""QFQ extensions retain an established price basis and append only safe rows."""
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
import os
from types import SimpleNamespace
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

from stock_ingest import qfq
from stock_ingest.cli import failure_policy
from stock_ingest.models import Security
from stock_ingest.storage import Database
from test_qfq import DAY, NEXT, SECURITY, SYMBOL, MemoryDB, bar, batch


THIRD, FOURTH = NEXT + timedelta(days=1), NEXT + timedelta(days=2)
CALENDAR = [DAY, NEXT, THIRD, FOURTH]
CONFIG = SimpleNamespace(qfq_sources={"sh": ["tencent", "sohu"]}, source_attempts=2)


class IncrementalMemoryDB(MemoryDB):
    """Keep original SQL/rollback assertions and expose persisted history reads."""

    def __init__(self):
        super().__init__()
        self.deleted_snapshots = 0
        self.insert_sequence = 0

    def execute(self, statement, params=()):
        normalized = " ".join(statement.split())
        if normalized.startswith("SELECT trade_date,open,high,low,close,snapshot_id,quality FROM daily_bar_qfq"):
            assert params == (SYMBOL,)
            assert "ORDER BY trade_date" in normalized
            rows = [deepcopy(value) for _, value in sorted(self.daily.items())]
            return SimpleNamespace(fetchall=lambda: rows)
        if normalized.startswith("DELETE FROM daily_bar_qfq"):
            self.deleted_snapshots += 1
        if normalized.startswith("INSERT INTO daily_bar_qfq"):
            assert params[1] not in self.daily, "Incremental publication must not overwrite existing rows"
            result = super().execute(statement, params)
            self.insert_sequence += 1
            self.daily[params[1]]["verified_at"] = self.insert_sequence
            return result
        return super().execute(statement, params)


def collect(db, rows=None, *, end=DAY, floor=DAY, refresh=False, config=CONFIG,
            calendar=CALENDAR, security=SECURITY, mutations=None, run_id="run"):
    calls = []
    rows = [bar(day) for day in calendar] if rows is None else rows

    def fetch(transport, provider, symbol, start, finish, attempts):
        calls.append((provider.source, start, finish))
        selected = rows.get(provider.source, []) if isinstance(rows, dict) else rows
        selected = [value for value in selected if start <= value.date <= finish]
        value = batch(provider.source, selected, start, finish)
        if provider.source == "sohu":
            value.metadata.update(price_basis_check="sohu_qfq_contract", requested_adjust="qfq")
        if mutations:
            mutations(value)
        return value, [], None

    result = qfq.collect_qfq_security(config, db, object(), security, calendar, floor, end,
        run_id, refresh=refresh, fetch_source=fetch, failure_policy=failure_policy)
    return result, calls


def assert_full_refresh(db, previous_snapshot, calls, end, floor=DAY):
    assert ("tencent", floor, end) in calls
    assert db.checkpoint["snapshot_id"] != previous_snapshot
    assert len({value["snapshot_id"] for value in db.daily.values()}) == 1


def test_unchanged_history_fetches_only_new_peer_rows_and_preserves_old_publication():
    db = IncrementalMemoryDB()
    collect(db)
    old = deepcopy(db.daily[DAY])
    old_snapshot = db.checkpoint["snapshot_id"]
    result, calls = collect(db, end=NEXT, run_id="next-run")

    assert result["status"] == "VERIFIED"
    assert calls == [("sohu", DAY, NEXT), ("tencent", NEXT, NEXT)]
    assert db.daily[DAY] == old
    assert db.daily[NEXT]["verified_run"] == "next-run"
    assert db.daily[NEXT]["snapshot_id"] == old_snapshot
    assert db.checkpoint["snapshot_id"] == old_snapshot
    assert db.checkpoint["published_end"] == NEXT
    assert db.checkpoint["verified_rows"] == 2
    assert db.deleted_snapshots == 1
    report = result["report"]
    assert report["collection_mode"] == "incremental"
    assert report["history_check"]["previous_snapshot_id"] == old_snapshot
    assert report["history_check"]["previous_window"]["end"] == str(DAY)
    assert report["expected_dates"] == report["checked_dates"] == [str(DAY), str(NEXT)]
    assert report["verified_rows"] == 2


def test_changed_historical_price_requests_whole_window_and_replaces_snapshot():
    db = IncrementalMemoryDB()
    collect(db)
    old_snapshot = db.checkpoint["snapshot_id"]
    result, calls = collect(db, [bar(value="6"), bar(NEXT, "7")], end=NEXT)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, old_snapshot, calls, NEXT)
    assert ("tencent", NEXT, NEXT) not in calls
    assert db.daily[DAY]["close"] == 6
    assert db.daily[NEXT]["close"] == 7


@pytest.mark.parametrize("field,value", [("open", "12.5"), ("high", "14"), ("low", "10"), ("close", "12.5")])
def test_an_earlier_changed_ohlc_field_refreshes_even_when_latest_old_day_matches(field, value):
    db = IncrementalMemoryDB()
    collect(db, end=NEXT)
    snapshot_id = db.checkpoint["snapshot_id"]
    revised = replace(bar(), **{field: type(bar().open)(value)})
    result, calls = collect(db, [revised, bar(NEXT), bar(THIRD)], end=THIRD)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, THIRD)
    assert ("tencent", THIRD, THIRD) not in calls
    assert db.daily[DAY][field] == getattr(revised, field)


@pytest.mark.parametrize("change", [
    lambda value: value.raw_ids.clear(),
    lambda value: value.metadata.update(adjustment="unadjusted"),
    lambda value: value.metadata.update(price_basis_check="unexpected_basis"),
    lambda value: value.metadata.update(possible_window_truncation=True),
    lambda value: value.bars.pop(0),
    lambda value: value.bars.append(value.bars[0]),
])
def test_missing_or_invalid_historical_observation_cannot_authorize_append(change):
    db = IncrementalMemoryDB()
    collect(db)
    old_snapshot = db.checkpoint["snapshot_id"]

    def mutate(value):
        if value.source == "sohu":
            change(value)

    result, calls = collect(db, end=NEXT, mutations=mutate)
    assert ("tencent", DAY, NEXT) in calls
    assert ("tencent", NEXT, NEXT) not in calls
    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, old_snapshot, calls, NEXT)
    assert result["report"]["arbitration_counts"] == {"tencent_snapshot_fallback": 2}
    assert all(value["quality"]["price_check"]["selected_source"] == "tencent"
               for value in db.daily.values())


def test_new_arbitration_without_history_source_support_retries_entire_window():
    db = IncrementalMemoryDB()
    collect(db)
    old_snapshot = db.checkpoint["snapshot_id"]
    rows = {"sohu": [bar(), bar(NEXT, "13")],
            "tencent": [bar(value="6"), bar(NEXT, "7")]}
    result, calls = collect(db, rows, end=NEXT)

    assert result["status"] == "VERIFIED"
    assert ("tencent", NEXT, NEXT) in calls
    assert_full_refresh(db, old_snapshot, calls, NEXT)
    assert db.daily[DAY]["close"] == 6
    assert db.daily[NEXT]["close"] == 7


def test_missing_new_session_preserves_previous_rows_and_published_cutoff():
    db = IncrementalMemoryDB()
    collect(db)
    old = deepcopy(db.daily)
    result, _ = collect(db, [bar()], end=NEXT)

    assert result["status"] == "PENDING"
    assert db.daily == old
    assert db.checkpoint["published_end"] == DAY
    assert db.checkpoint["snapshot_id"] == old[DAY]["snapshot_id"]
    assert result["verified_rows"] == 0


def test_incremental_insert_failure_rolls_back_rows_and_checkpoint():
    db = IncrementalMemoryDB()
    collect(db)
    before = deepcopy((db.daily, db.checkpoint))
    db.fail_insert = True

    with pytest.raises(RuntimeError, match="injected"):
        collect(db, end=NEXT)
    assert (db.daily, db.checkpoint) == before
    assert db.deleted_snapshots == 1


@pytest.mark.parametrize("change,reason", [("checkpoint", "checkpoint changed"),
                                            ("history", "historical rows changed"),
                                            ("suspension", "suspension evidence")])
def test_changed_publication_preconditions_during_fetch_do_not_publish_or_undo_other_writer(change, reason):
    db = IncrementalMemoryDB()
    if change == "suspension":
        db.suspended.add(DAY)
        collect(db, [])
        rows = [bar(NEXT)]
    else:
        collect(db)
        rows = [bar(), bar(NEXT)]
    concurrent_state = []

    def mutate(value):
        if value.source != "tencent":
            return
        if change == "checkpoint":
            db.checkpoint["run_id"] = "concurrent-run"
        elif change == "history":
            db.daily[DAY]["close"] -= 1
        else:
            db.suspended.clear()
        concurrent_state.append(deepcopy((db.daily, db.checkpoint, db.suspended)))

    with pytest.raises(RuntimeError, match=reason):
        collect(db, rows, end=NEXT, mutations=mutate)
    assert concurrent_state
    assert (db.daily, db.checkpoint, db.suspended) == concurrent_state[-1]
    assert NEXT not in db.daily
    assert db.deleted_snapshots == 1


def test_unchanged_cutoff_skips_sources_after_incremental_extension():
    db = IncrementalMemoryDB()
    collect(db)
    collect(db, end=NEXT)
    before = deepcopy((db.daily, db.checkpoint))
    result, calls = collect(db, end=NEXT)

    assert result["status"] == "SKIPPED"
    assert not calls
    assert (db.daily, db.checkpoint) == before


def test_consecutive_extensions_keep_all_previous_rows_and_snapshot_identity():
    db = IncrementalMemoryDB()
    collect(db)
    snapshot_id = db.checkpoint["snapshot_id"]
    for end in [NEXT, THIRD, FOURTH]:
        before = deepcopy(db.daily)
        result, calls = collect(db, end=end, run_id=f"run-{end}")
        assert result["status"] == "VERIFIED"
        assert calls == [("sohu", DAY, end), ("tencent", end, end)]
        assert {day: db.daily[day] for day in before} == before
        assert db.checkpoint["snapshot_id"] == snapshot_id
        assert db.checkpoint["verified_rows"] == CALENDAR.index(end) + 1
    assert db.deleted_snapshots == 1


def test_incremental_window_starts_after_old_cutoff_across_nontrading_gap():
    db = IncrementalMemoryDB()
    collect(db)
    result, calls = collect(db, end=FOURTH, calendar=[DAY, FOURTH])

    assert result["status"] == "VERIFIED"
    assert calls == [("sohu", DAY, FOURTH), ("tencent", NEXT, FOURTH)]
    assert sorted(db.daily) == [DAY, FOURTH]
    assert result["expected_sessions"] == 2


def test_explicit_refresh_bypasses_unchanged_history_optimization():
    db = IncrementalMemoryDB()
    collect(db)
    snapshot_id = db.checkpoint["snapshot_id"]
    result, calls = collect(db, end=NEXT, refresh=True)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, NEXT)
    assert ("tencent", NEXT, NEXT) not in calls


@pytest.mark.parametrize("config", [
    SimpleNamespace(qfq_sources={"sh": ["tencent", "eastmoney"]}, source_attempts=2),
    SimpleNamespace(qfq_sources={"sh": ["tencent", "eastmoney"]},
                    qfq_fallback_sources={"sh": ["sohu"]}, source_attempts=2),
])
def test_sohu_must_be_a_regular_configured_source_for_incremental_mode(config):
    db = IncrementalMemoryDB()
    collect(db, config=config)
    snapshot_id = db.checkpoint["snapshot_id"]
    result, calls = collect(db, end=NEXT, config=config)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, NEXT)
    assert ("sohu", DAY, NEXT) not in calls


def test_invalidated_old_suspension_dependency_forces_whole_window_validation():
    db = IncrementalMemoryDB()
    db.suspended.add(DAY)
    collect(db, [])
    snapshot_id = db.checkpoint["snapshot_id"]
    db.suspended.clear()
    result, calls = collect(db, end=NEXT)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, NEXT)
    assert ("tencent", NEXT, NEXT) not in calls
    assert DAY in db.daily


def test_still_confirmed_old_suspension_allows_incremental_extension():
    db = IncrementalMemoryDB()
    db.suspended.add(DAY)
    collect(db, [])
    snapshot_id = db.checkpoint["snapshot_id"]
    result, calls = collect(db, [bar(NEXT)], end=NEXT)

    assert result["status"] == "VERIFIED"
    assert calls == [("sohu", DAY, NEXT), ("tencent", NEXT, NEXT)]
    assert db.checkpoint["snapshot_id"] == snapshot_id
    assert db.checkpoint["verified_rows"] == 1
    assert result["checked_sessions"] == 2
    assert result["report"]["confirmed_suspensions"] == [str(DAY)]


@pytest.mark.parametrize("change", ["floor", "listing", "calendar"])
def test_changed_date_scope_rebuilds_instead_of_splicing_old_history(change):
    db = IncrementalMemoryDB()
    collect(db, end=NEXT)
    snapshot_id = db.checkpoint["snapshot_id"]
    kwargs = dict(end=THIRD)
    if change == "floor":
        kwargs["floor"] = NEXT
    elif change == "listing":
        kwargs["security"] = Security(SYMBOL, "test", listed_date=NEXT)
    else:
        kwargs["calendar"] = [NEXT, THIRD]
    result, calls = collect(db, **kwargs)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, THIRD, kwargs.get("floor", DAY))
    assert DAY not in db.daily


def test_pending_previous_attempt_is_not_reused_as_verified_history():
    db = IncrementalMemoryDB()
    collect(db)
    collect(db, [bar()], end=NEXT)
    snapshot_id = db.checkpoint["snapshot_id"]
    result, calls = collect(db, end=THIRD)

    assert result["status"] == "VERIFIED"
    assert_full_refresh(db, snapshot_id, calls, THIRD)
    assert ("tencent", NEXT, THIRD) not in calls


@pytest.mark.skipif(not os.environ.get("STOCK_INGEST_TEST_DSN"), reason="Set isolated test database DSN")
def test_postgres_incremental_retains_timestamp_view_membership_and_atomic_rollback():
    dsn = os.environ["STOCK_INGEST_TEST_DSN"]
    schema = "test_qfq_incremental_" + uuid4().hex
    db = Database(dsn, schema=schema)
    try:
        db.init_schema()
        qfq.init_qfq_schema(db)
        db.upsert_securities([SECURITY])
        run_id = db.start_run(DAY, THIRD, [SYMBOL], {"test": "qfq_incremental"})
        first, _ = collect(db, run_id=run_id)
        assert first["status"] == "VERIFIED"
        with db._connection() as conn:
            old = conn.execute("SELECT * FROM daily_bar_qfq ORDER BY trade_date").fetchall()
        second, calls = collect(db, end=NEXT, run_id=run_id)
        assert second["status"] == "VERIFIED"
        assert calls == [("sohu", DAY, NEXT), ("tencent", NEXT, NEXT)]
        with db._connection() as conn:
            stored = conn.execute("SELECT * FROM daily_bar_qfq ORDER BY trade_date").fetchall()
            assert stored[0] == old[0]
            current = conn.execute("SELECT * FROM daily_bar_qfq_current ORDER BY trade_date").fetchall()
            assert len(current) == 2
            assert {value["snapshot_id"] for value in current} == {old[0]["snapshot_id"]}
            assert {value["snapshot_end"] for value in current} == {NEXT}
            checkpoint = conn.execute("SELECT * FROM qfq_checkpoint").fetchone()
            conn.execute("ALTER TABLE daily_bar_qfq ADD CONSTRAINT reject_new_day CHECK (trade_date <> '2026-06-03')")
        with pytest.raises(psycopg.errors.CheckViolation):
            collect(db, end=THIRD, run_id=run_id)
        with db._connection() as conn:
            assert conn.execute("SELECT * FROM daily_bar_qfq ORDER BY trade_date").fetchall() == stored
            assert conn.execute("SELECT * FROM qfq_checkpoint").fetchone() == checkpoint
            conn.execute("ALTER TABLE daily_bar_qfq DROP CONSTRAINT reject_new_day")
        third, _ = collect(db, end=THIRD, run_id=run_id)
        assert third["status"] == "VERIFIED"
        with db._connection() as conn:
            current = conn.execute("SELECT * FROM daily_bar_qfq_current ORDER BY trade_date").fetchall()
            assert len(current) == 3
            assert current[0]["verified_at"] == old[0]["verified_at"]
            assert {value["snapshot_end"] for value in current} == {THIRD}
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
