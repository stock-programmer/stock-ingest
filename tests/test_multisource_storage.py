"""Publication-boundary tests: fake transactions and opt-in isolated PG schema."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import date
from decimal import Decimal
import os
from types import SimpleNamespace
import uuid

import psycopg
from psycopg import sql
import pytest

from stock_ingest.models import Bar, Batch, Issue, Security
from stock_ingest.storage import Database
from stock_ingest.validation import verify, verify_many


DAY = date(2026, 6, 1)
NEXT = date(2026, 6, 2)
SYMBOL = "sh.600519"
SECURITY = Security(SYMBOL, "test security")


def bar(day=DAY, *, close="12.34", volume="1000", amount="12340"):
    return Bar(day, Decimal("12"), Decimal("13"), Decimal("11"), Decimal(close),
               Decimal(volume) if volume is not None else None,
               Decimal(amount) if amount is not None else None, True)


def batch(source, rows=None, **metadata):
    return Batch(source, SYMBOL, [bar()] if rows is None else rows, ["raw-" + source],
                 {"adjustment": "unadjusted", "source_family": source,
                  "volume_resolution": "1", "amount_resolution": "0.01", **metadata})


def decision(batches, days=None):
    days = [DAY] if days is None else days
    return verify_many(SECURITY, batches, days, min(days), max(days))


class MemoryDatabase(Database):
    """Exercise real persistence SQL/parameters without a database connection."""
    def __init__(self):
        super().__init__("never-connect")
        self.observations, self.daily, self.issues, self.checkpoints = {}, {}, {}, {}
        self.transactions = 0

    @contextmanager
    def _connection(self):
        self.transactions += 1
        before = deepcopy((self.observations, self.daily, self.issues, self.checkpoints))
        try:
            yield self
        except Exception:
            self.observations, self.daily, self.issues, self.checkpoints = before
            raise

    def execute(self, statement, params):
        statement = " ".join(statement.split())
        rows = []
        if statement.startswith("SELECT symbol FROM security"):
            rows = [{"symbol": SYMBOL}]
        elif statement.startswith("INSERT INTO source_observation"):
            self.observations.setdefault(params[0], {
                "source": params[1], "symbol": params[2], "trade_date": params[3],
                "value": params[4].obj, "raw_ids": params[5].obj, "metadata": params[6].obj,
            })
        elif statement.startswith("INSERT INTO data_issue"):
            self.issues[params[0]] = {"kind": params[4], "severity": params[5], "detail": params[6].obj}
        elif statement.startswith("SELECT trade_date, open"):
            rows = list(self.daily.values())
        elif statement.startswith("DELETE FROM daily_bar"):
            for day in params[1]:
                self.daily.pop(day, None)
        elif statement.startswith("INSERT INTO daily_bar"):
            self.daily[params[1]] = {
                "symbol": params[0], "trade_date": params[1], "open": params[2], "high": params[3],
                "low": params[4], "close": params[5], "volume": params[6], "amount": params[7],
                "primary_observation": params[8], "secondary_observation": params[9], "quality": params[10].obj,
            }
        elif statement.startswith("INSERT INTO task_checkpoint"):
            self.checkpoints[(params[1], params[2])] = params[3]
        return SimpleNamespace(fetchone=lambda: rows[0] if rows else None,
                               fetchall=lambda: rows, rowcount=1)


def seed(db):
    sources = [batch("a"), batch("b")]
    result = verify(SECURITY, *sources, [DAY], DAY, DAY)
    db.save_result("initial", SYMBOL, *sources, result, DAY, DAY)
    return deepcopy(db.daily[DAY])


def test_each_date_selects_its_own_witnesses_and_retains_all_source_evidence():
    db = MemoryDatabase()
    sources = [batch("a", [bar(), bar(NEXT, close="12.35")]),
               batch("b", [bar(), bar(NEXT)]), batch("c", [bar(close="12.35"), bar(NEXT)])]
    result = decision(sources, [DAY, NEXT])
    assert len(result.verified) == 2
    db.save_multi_result("run", SYMBOL, sources, result, DAY, NEXT)
    assert len(db.observations) == 6
    assert db.checkpoints[(DAY, NEXT)] == "VERIFIED"
    for day, witnesses in [(DAY, ["a", "b"]), (NEXT, ["b", "c"])]:
        row = db.daily[day]
        assert row["quality"]["witness_sources"] == witnesses
        assert row["quality"]["sources"] == ["a", "b", "c"]
        assert set(row["quality"]["observation_ids"]) == {"a", "b", "c"}
        assert all(len(ids) == 1 for ids in row["quality"]["observation_ids"].values())
        assert row["quality"]["source_raw_ids"] == {source: ["raw-" + source] for source in "abc"}
        assert [db.observations[row[field]]["source"] for field in
                ("primary_observation", "secondary_observation")] == witnesses
        assert row["quality"]["field_checks"]["dissenting_sources"]
    assert all(issue["severity"] == "warning" for issue in db.issues.values())


@pytest.mark.parametrize("change", ["family", "raw", "adjusted", "symbol", "prices"])
def test_forged_witness_evidence_is_rejected_before_any_transaction(change):
    db = MemoryDatabase()
    sources = [batch("a"), batch("b")]
    result = decision(sources)
    if change == "family": sources[1].metadata["source_family"] = "a"
    if change == "raw": sources[1].raw_ids = []
    if change == "adjusted": sources[1].metadata["adjustment"] = "qfq"
    if change == "symbol": sources[1].symbol = "sz.000001"
    if change == "prices": sources[1].bars = [bar(close="12.35")]
    with pytest.raises(ValueError):
        db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)
    assert db.transactions == 0


@pytest.mark.parametrize("field", ["volume", "amount"])
def test_optional_field_cannot_publish_fabricated_value_or_hide_conflicting_values(field):
    db = MemoryDatabase()
    sources = [batch("a"), batch("b"), batch("c")]
    result = decision(sources)
    result.verified[0] = replace(result.verified[0], **{field: Decimal("7")})
    result.field_checks[str(DAY)][field]["value"] = "7"
    with pytest.raises(ValueError, match="consensus evidence"):
        db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)
    # Null does not authorize suppressing a disagreement that requires review.
    sources[1].bars = [replace(bar(), **{field: Decimal("7")})]
    sources[2].bars = [replace(bar(), **{field: Decimal("8")})]
    result.verified[0] = replace(bar(), **{field: None})
    result.field_checks[str(DAY)][field].update(value=None, supporting_sources=[])
    with pytest.raises(ValueError, match="consensus evidence"):
        db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)
    assert db.transactions == 0


def test_precision_bridge_cannot_be_laundered_as_optional_consensus():
    db = MemoryDatabase()
    result = decision([batch("a"), batch("b"), batch("c")])
    sources = [batch("a", [bar(volume="100")], volume_resolution="4"),
               batch("b", [bar(volume="99")]), batch("c", [bar(volume="101")])]
    result.verified[0] = bar(volume="99")
    result.field_checks[str(DAY)]["volume"].update(value="99", supporting_sources=["a", "b"])
    with pytest.raises(ValueError, match="consensus evidence"):
        db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)


def test_activity_support_can_include_an_ohlc_dissenter():
    db = MemoryDatabase()
    sources = [batch("a", [bar(volume="100")]), batch("b", [bar(volume="101")]),
               batch("c", [bar(close="12.35", volume="100")])]
    result = decision(sources)
    assert result.field_checks[str(DAY)]["witness_sources"] == ["a", "b"]
    assert result.field_checks[str(DAY)]["volume"]["supporting_sources"] == ["a", "c"]
    db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)
    assert db.daily[DAY]["volume"] == Decimal("100")


@pytest.mark.parametrize("metadata", [{"adjustment": "qfq"}, {"source_family": ""}, {}])
def test_invalid_nonwitness_source_is_archived_without_blocking_consensus(metadata):
    db = MemoryDatabase()
    invalid = batch("c", [bar(close="12.99")], **metadata)
    if not metadata:
        invalid.raw_ids = []
    sources = [batch("a"), batch("b"), invalid]
    result = decision(sources)
    assert len(result.verified) == 1
    db.save_multi_result("run", SYMBOL, sources, result, DAY, DAY)
    assert len(db.observations) == 3
    assert db.daily[DAY]["quality"]["field_checks"]["invalid_sources"]


def test_single_source_refresh_failure_keeps_previous_verified_price():
    db = MemoryDatabase()
    original = seed(db)
    sources = [batch("a")]
    result = decision(sources)
    assert not result.verified
    db.save_multi_result("retry", SYMBOL, sources, result, DAY, DAY)
    assert db.daily[DAY] == original
    assert db.checkpoints[(DAY, DAY)] == "PENDING"


def test_resolved_dissent_keeps_successful_consensus_but_unresolved_conflict_withdraws():
    db = MemoryDatabase()
    seed(db)
    sources = [batch("a"), batch("b"), batch("c", [bar(close="12.35")])]
    result = decision(sources)
    db.save_multi_result("resolved", SYMBOL, sources, result, DAY, DAY)
    assert db.daily[DAY]["close"] == Decimal("12.34")
    assert db.checkpoints[(DAY, DAY)] == "VERIFIED"
    sources[1].bars = [bar(close="12.36")]
    result = decision(sources)
    assert not result.verified
    db.save_multi_result("conflicted", SYMBOL, sources, result, DAY, DAY)
    assert db.daily == {}
    assert db.checkpoints[(DAY, DAY)] == "PENDING"


def test_error_on_published_date_rolls_back_observations_and_prices():
    db = MemoryDatabase()
    seed(db)
    original = deepcopy((db.daily, db.observations, db.issues, db.checkpoints))
    sources = [batch("a"), batch("b"), batch("c")]
    result = decision(sources)
    result.issues.append(Issue(SYMBOL, "numeric_conflict", {}, DAY))
    with pytest.raises(ValueError, match="unresolved error"):
        db.save_multi_result("rejected", SYMBOL, sources, result, DAY, DAY)
    assert (db.daily, db.observations, db.issues, db.checkpoints) == original


def test_suspension_requires_explicit_status_without_trading_counterevidence():
    db = MemoryDatabase()
    suspended = replace(bar(), open=Decimal(0), high=Decimal(0), low=Decimal(0), close=Decimal(0),
                        volume=Decimal(0), amount=None, is_trading=False)
    sources = [batch("a", [suspended]), batch("b", [])]
    result = decision(sources)
    assert result.checked_dates == [DAY]
    db.save_multi_result("suspended", SYMBOL, sources, result, DAY, DAY)
    assert db.daily == {}
    assert db.checkpoints[(DAY, DAY)] == "VERIFIED"
    sources[0].bars = []
    with pytest.raises(ValueError, match="explicit suspension"):
        db.save_multi_result("fabricated", SYMBOL, sources, result, DAY, DAY)


def test_forged_result_cannot_hide_a_valid_explicit_suspension_from_price_voting():
    db = MemoryDatabase()
    sources = [batch("b"), batch("c")]
    result = decision(sources)
    suspended = replace(bar(), open=Decimal(0), high=Decimal(0), low=Decimal(0), close=Decimal(0),
                        volume=Decimal(0), amount=None, is_trading=False)
    sources.append(batch("a", [suspended]))
    with pytest.raises(ValueError, match="explicit suspension"):
        db.save_multi_result("fabricated", SYMBOL, sources, result, DAY, DAY)
    assert db.transactions == 0


def test_forged_result_cannot_publish_all_zero_activity_without_suspension_evidence():
    db = MemoryDatabase()
    sources = [batch("a"), batch("b")]
    result = decision(sources)
    sources = [batch("a", [bar(volume="0", amount="0")]), batch("b", [bar(volume="0", amount="0")])]
    result.verified[0] = bar(volume="0", amount="0")
    for field in ("volume", "amount"):
        result.field_checks[str(DAY)][field]["value"] = "0"
    with pytest.raises(ValueError, match="zero activity"):
        db.save_multi_result("fabricated", SYMBOL, sources, result, DAY, DAY)
    assert db.transactions == 0


@pytest.fixture
def postgres_db():
    dsn = os.environ.get("STOCK_INGEST_TEST_DSN")
    if not dsn:
        pytest.skip("Set STOCK_INGEST_TEST_DSN for isolated-schema PostgreSQL tests")
    schema = "test_multi_" + uuid.uuid4().hex
    db = Database(dsn, schema=schema)
    db.init_schema()
    db.upsert_securities([SECURITY])
    run = db.start_run(DAY, NEXT, [SYMBOL], {})
    try:
        yield db, run
    finally:
        assert schema.startswith("test_multi_") and len(schema) == len("test_multi_") + 32
        with psycopg.connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_postgres_roundtrip_all_evidence_dynamic_witnesses_and_rollback(postgres_db):
    db, run = postgres_db
    sources = [batch("a", [bar(), bar(NEXT, close="12.35")]),
               batch("b", [bar(), bar(NEXT)]), batch("c", [bar(close="12.35"), bar(NEXT)])]
    result = decision(sources, [DAY, NEXT])
    db.save_multi_result(run, SYMBOL, sources, result, DAY, NEXT)
    with db._connection() as conn:
        saved = conn.execute("SELECT * FROM daily_bar ORDER BY trade_date").fetchall()
        assert len(saved) == 2
        assert conn.execute("SELECT count(*) AS n FROM source_observation").fetchone()["n"] == 6
        assert [row["quality"]["witness_sources"] for row in saved] == [["a", "b"], ["b", "c"]]
        for row in saved:
            assert row["primary_observation"] != row["secondary_observation"]
            assert len(row["quality"]["observation_ids"]) == 3
    sources.append(batch("d", [bar(), bar(NEXT)]))
    broken = decision(sources, [DAY, NEXT])
    broken.issues.append(Issue(SYMBOL, "unresolved_test_conflict", {}, NEXT))
    with pytest.raises(ValueError, match="unresolved error"):
        db.save_multi_result(run, SYMBOL, sources, broken, DAY, NEXT)
    with db._connection() as conn:
        assert conn.execute("SELECT * FROM daily_bar ORDER BY trade_date").fetchall() == saved
        assert conn.execute("SELECT count(*) AS n FROM source_observation").fetchone()["n"] == 6
