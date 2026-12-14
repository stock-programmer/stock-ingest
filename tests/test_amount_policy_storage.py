"""Configured currency tolerance must be enforced again before publication."""
import os
import uuid
from decimal import Decimal

import psycopg
from psycopg import sql
import pytest

from stock_ingest.storage import Database
from stock_ingest.validation import verify, verify_many
from test_multisource_storage import MemoryDatabase, SECURITY, SYMBOL, DAY, bar, batch


@pytest.mark.parametrize("multi", [False, True])
@pytest.mark.parametrize("stored_tolerance, proposed_difference, accepted", [
    ("1000000", "1000000", True),
    ("1000000", "1000000.01", False),
    ("0", "50.01", False),
])
def test_storage_uses_its_configured_limit_not_the_proposed_proof(multi, stored_tolerance,
                                                               proposed_difference, accepted):
    sources = [batch("a", [bar(amount="2000000")]),
               batch("b", [bar(amount=str(Decimal("2000000") + Decimal(proposed_difference)))])]
    proposed = Decimal(stored_tolerance) if accepted else Decimal("2000000")
    result = (verify_many(SECURITY, sources, [DAY], DAY, DAY, amount_tolerance_cny=proposed) if multi else
              verify(SECURITY, *sources, [DAY], DAY, DAY, amount_tolerance_cny=proposed))
    assert result.verified
    db = MemoryDatabase()
    db.amount_tolerance_cny = Decimal(stored_tolerance)
    save = lambda: (db.save_multi_result("policy-test", SYMBOL, sources, result, DAY, DAY) if multi else
                    db.save_result("policy-test", SYMBOL, *sources, result, DAY, DAY))
    if accepted:
        save()
        assert db.daily[DAY]["amount"] == Decimal("2000000")
    else:
        with pytest.raises(ValueError):
            save()
        assert not db.daily and db.transactions == 0


@pytest.mark.parametrize("multi", [False, True])
def test_amount_policy_evidence_cannot_claim_a_different_limit(multi):
    sources = [batch("a", [bar(amount="2000000")]), batch("b", [bar(amount="2000050")])]
    tolerance = Decimal("1000000")
    result = (verify_many(SECURITY, sources, [DAY], DAY, DAY, amount_tolerance_cny=tolerance) if multi else
              verify(SECURITY, *sources, [DAY], DAY, DAY, amount_tolerance_cny=tolerance))
    result.field_checks[str(DAY)]["amount"]["tolerance_cny"] = "2000000"
    db = MemoryDatabase()
    db.amount_tolerance_cny = tolerance
    with pytest.raises(ValueError, match="proof differs"):
        if multi:
            db.save_multi_result("tampered", SYMBOL, sources, result, DAY, DAY)
        else:
            db.save_result("tampered", SYMBOL, *sources, result, DAY, DAY)
    assert not db.daily and db.transactions == 0


@pytest.mark.parametrize("alter", ["hide_status", "remove_proof"])
def test_dual_amount_audit_cannot_be_disabled_by_untrusted_labels(alter):
    sources = [batch("a", [bar(amount="2000000")]), batch("b", [bar(amount="3000000")])]
    result = verify(SECURITY, *sources, [DAY], DAY, DAY, amount_tolerance_cny=Decimal("1000000"))
    if alter == "hide_status":
        result.field_checks[str(DAY)]["amount"]["status"] = "precision_consistent"
    else:
        result.field_checks.clear()
    db = MemoryDatabase()
    with pytest.raises(ValueError, match="configured tolerance evidence"):
        db.save_result("forged", SYMBOL, *sources, result, DAY, DAY)
    assert not db.daily and db.transactions == 0


def test_amount_tolerance_round_trip_in_isolated_postgres_schema():
    dsn = os.environ.get("STOCK_INGEST_TEST_DSN")
    if not dsn:
        pytest.skip("Set STOCK_INGEST_TEST_DSN for PostgreSQL integration tests")
    schema = "test_amount_" + uuid.uuid4().hex
    db = Database(dsn, schema=schema, amount_tolerance_cny=Decimal("1000000"))
    try:
        db.init_schema()
        db.upsert_securities([SECURITY])
        run_id = db.start_run(DAY, DAY, [SYMBOL], {"amount_tolerance_cny": "1000000"})
        sources = [batch("a", [bar(amount="2000000")]), batch("b", [bar(amount="3000000")])]
        result = verify_many(SECURITY, sources, [DAY], DAY, DAY, amount_tolerance_cny=Decimal("1000000"))
        db.save_multi_result(run_id, SYMBOL, sources, result, DAY, DAY)
        with db._connection() as conn:
            row = conn.execute("SELECT amount, quality FROM daily_bar").fetchone()
            assert row["amount"] == Decimal("2000000")
            assert row["quality"]["field_checks"]["amount"]["tolerance_cny"] == "1000000"
            assert conn.execute("SELECT status FROM task_checkpoint").fetchone()["status"] == "VERIFIED"
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
