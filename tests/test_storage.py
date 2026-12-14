"""Real PostgreSQL transaction tests (isolated temporary schema, no server setup).

Run with STOCK_INGEST_TEST_DSN pointing at a disposable/test-enabled database.
"""
from __future__ import annotations

import os
import unittest
import uuid
from datetime import date
from decimal import Decimal

import psycopg
from psycopg import sql

from stock_ingest.models import Bar, Batch, CheckResult, Industry, Issue, Security
from stock_ingest.storage import Database


DSN = os.environ.get("STOCK_INGEST_TEST_DSN")
DAY = date(2026, 6, 1)
NEXT_DAY = date(2026, 6, 2)
SYMBOL = "sh.600519"


def bar(day: date = DAY, close: str = "12.34") -> Bar:
    return Bar(day, Decimal("12.00"), Decimal("12.90"), Decimal("11.90"),
               Decimal(close), Decimal("123400"), Decimal("1522756.00"), True)


def batch(source: str, bars: list[Bar], raw_id: str) -> Batch:
    return Batch(source, SYMBOL, bars, [raw_id], {"adjustment": "unadjusted"})


@unittest.skipUnless(DSN, "Set STOCK_INGEST_TEST_DSN for PostgreSQL integration tests")
class StorageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.schema = "test_stock_" + uuid.uuid4().hex
        self.db = Database(DSN, schema=self.schema)
        self.db.init_schema()
        self.db.upsert_securities([Security(SYMBOL, "贵州茅台", source="official", raw_ids=("master",))])
        self.run = self.db.start_run(DAY, NEXT_DAY, [SYMBOL], {"price_basis": "unadjusted"})

    def tearDown(self) -> None:
        with psycopg.connect(DSN) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))

    def rows(self, table: str) -> list[dict]:
        with self.db._connection() as conn:
            return conn.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(table))).fetchall()

    def save_success(self, end: date = DAY) -> None:
        bars = [bar()] if end == DAY else [bar(), bar(NEXT_DAY)]
        result = CheckResult(verified=bars, expected_dates=[b.date for b in bars],
                             checked_dates=[b.date for b in bars])
        self.db.save_result(self.run, SYMBOL, batch("a", bars, "raw-a"),
                            batch("b", bars, "raw-b"), result, DAY, end)

    def test_replay_is_idempotent_and_decimal_provenance_survives(self) -> None:
        self.save_success()
        self.save_success()
        published = self.rows("daily_bar")
        self.assertEqual(len(published), 1)
        self.assertEqual(published[0]["close"], Decimal("12.34"))
        self.assertEqual(published[0]["quality"]["primary_raw_ids"], ["raw-a"])
        self.assertEqual(len(self.rows("source_observation")), 2)
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [])
        self.assertEqual(self.db.pending_symbols(DAY, NEXT_DAY, [SYMBOL]), [SYMBOL])

    def test_conflicting_revision_withdraws_price_retains_evidence_and_invalidates_overlap(self) -> None:
        self.save_success(NEXT_DAY)
        revised = bar(close="12.35")
        result = CheckResult(issues=[Issue(SYMBOL, "price_conflict", {"close": ["12.34", "12.35"]}, DAY)],
                             expected_dates=[DAY], checked_dates=[])
        self.db.save_result(self.run, SYMBOL, batch("a", [bar()], "raw-a"),
                            batch("b", [revised], "raw-b-revised"), result, DAY, DAY)
        self.assertEqual([r["trade_date"] for r in self.rows("daily_bar")], [NEXT_DAY])
        self.assertEqual(len(self.rows("source_observation")), 5)
        self.assertEqual(self.db.pending_symbols(DAY, NEXT_DAY, [SYMBOL]), [SYMBOL])
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [SYMBOL])
        self.assertEqual(len(self.db.get_summary(self.run)["issues"]), 1)

    def test_bad_publication_rolls_back_with_prior_data_intact(self) -> None:
        self.save_success()
        impossible = bar(close="12.36")
        with self.assertRaisesRegex(ValueError, "lacks matching source prices"):
            self.db.save_result(self.run, SYMBOL, batch("a", [bar()], "raw-a"),
                                batch("b", [bar()], "raw-b"),
                                CheckResult(verified=[impossible], expected_dates=[DAY], checked_dates=[DAY]),
                                DAY, DAY)
        self.assertEqual(self.rows("daily_bar")[0]["close"], Decimal("12.34"))
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [])

    def test_failure_is_pending_and_success_resolves_same_run_issue(self) -> None:
        failed = CheckResult(issues=[Issue(SYMBOL, "provider_failure", {"source": "b"})], expected_dates=[DAY])
        self.db.save_result(self.run, SYMBOL, batch("a", [bar()], "raw-a"),
                            None, failed, DAY, DAY)
        self.assertEqual(self.rows("daily_bar"), [])
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [SYMBOL])
        self.save_success()
        self.assertEqual(self.db.get_summary(self.run)["issues"], [])
        self.assertEqual(len(self.rows("data_issue")), 1)
        self.assertIsNotNone(self.rows("data_issue")[0]["resolved_at"])

    def test_refresh_network_failure_retains_previous_verified_price_and_timestamp(self) -> None:
        self.save_success()
        original = self.rows("daily_bar")[0]
        refresh_run = self.db.start_run(DAY, DAY, [SYMBOL], {})
        failed = CheckResult(issues=[Issue(SYMBOL, "source_unavailable", {"secondary": False})],
                             expected_dates=[DAY])
        self.db.save_result(refresh_run, SYMBOL, batch("a", [bar()], "raw-a-refresh"),
                            None, failed, DAY, DAY)
        retained = self.rows("daily_bar")[0]
        self.assertEqual(retained, original)
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [SYMBOL])
        self.assertEqual(self.rows("task_checkpoint")[0]["run_id"], uuid.UUID(refresh_run))

    def test_changed_observation_with_other_source_unavailable_withdraws_old_price(self) -> None:
        self.save_success()
        refresh_run = self.db.start_run(DAY, DAY, [SYMBOL], {})
        failed = CheckResult(issues=[Issue(SYMBOL, "source_unavailable", {"secondary": False})],
                             expected_dates=[DAY])
        self.db.save_result(refresh_run, SYMBOL, batch("a", [bar(close="12.35")], "raw-a-revised"),
                            None, failed, DAY, DAY)
        self.assertEqual(self.rows("daily_bar"), [])
        self.assertEqual(len(self.rows("source_observation")), 3)
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [SYMBOL])

    def test_missing_session_without_contradictory_values_retains_previous_proof(self) -> None:
        self.save_success()
        original = self.rows("daily_bar")[0]
        missing = CheckResult(issues=[Issue(SYMBOL, "missing_session", {}, DAY)], expected_dates=[DAY])
        self.db.save_result(self.run, SYMBOL, batch("a", [], "raw-a-empty"),
                            batch("b", [], "raw-b-empty"), missing, DAY, DAY)
        self.assertEqual(self.rows("daily_bar")[0], original)
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [SYMBOL])

    def test_documented_suspension_completes_without_manufactured_bar(self) -> None:
        suspended = Bar(DAY, Decimal("0"), Decimal("0"), Decimal("0"), Decimal("0"),
                        Decimal("0"), Decimal("0"), False)
        checked = CheckResult(expected_dates=[DAY], checked_dates=[DAY])
        self.db.save_result(self.run, SYMBOL, batch("a", [suspended], "raw-a"),
                            batch("b", [], "raw-b"), checked, DAY, DAY)
        self.assertEqual(self.rows("daily_bar"), [])
        self.assertEqual(self.db.pending_symbols(DAY, DAY, [SYMBOL]), [])
        self.assertEqual(len(self.rows("source_observation")), 1)

    def test_master_and_industry_roundtrip_and_run_summary(self) -> None:
        self.db.upsert_industries([Industry(SYMBOL, DAY, "340000", "食品饮料", "340500", "白酒Ⅱ", status="mapped")])
        self.assertEqual(self.db.get_securities([SYMBOL])[0].name, "贵州茅台")
        self.assertEqual(self.db.get_securities([]), [])
        self.assertEqual(self.db.get_industry_status([SYMBOL]), {SYMBOL: "mapped"})
        self.save_success()
        self.db.finish_run(self.run, "completed", {"count": 1})
        report = self.db.get_summary(self.run)
        self.assertEqual(report["verified_rows"], 1)
        self.assertEqual(report["status"], "completed")
        self.assertEqual(self.db.latest_summary()["run_id"], self.run)

    def test_full_master_snapshot_removal_retains_history_without_invented_delisting(self) -> None:
        self.save_success()
        original_price = self.rows("daily_bar")[0]
        snapshot = [Security("sh.600000", "浦发银行"), Security("sz.000001", "平安银行"),
                    Security("bj.920002", "万达轴承")]
        self.db.sync_security_snapshot(snapshot)
        self.assertEqual({s.symbol for s in self.db.get_securities()}, {s.symbol for s in snapshot})
        removed = self.db.get_securities([SYMBOL])[0]
        self.assertEqual(removed.status, "not_in_latest_snapshot")
        self.assertIsNone(removed.delisted_date)
        self.assertEqual(self.rows("daily_bar")[0], original_price)
        self.assertEqual(len(self.rows("source_observation")), 2)

    def test_invalid_or_failed_master_snapshot_cannot_deactivate_or_partly_update(self) -> None:
        original = self.db.get_securities([SYMBOL])[0]
        complete = [Security(SYMBOL, "changed name"), Security("sz.000001", "平安银行"),
                    Security("bj.920002", "万达轴承")]
        for invalid in [[], complete[:2], [*complete, complete[0]]]:
            with self.subTest(size=len(invalid)):
                with self.assertRaises(ValueError):
                    self.db.sync_security_snapshot(invalid)
                self.assertEqual(self.db.get_securities([SYMBOL])[0], original)
        # A database constraint failure after the first upsert must also roll
        # back that earlier upsert, not merely skip the deactivation query.
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.db.sync_security_snapshot([complete[0], Security("sz.000001", ""), complete[2]])
        self.assertEqual(self.db.get_securities(), [original])

    def test_publication_rejects_missing_evidence_or_unchecked_dates(self) -> None:
        valid = CheckResult(verified=[bar()], expected_dates=[DAY], checked_dates=[DAY])
        for adjustment, raw_ids in [("qfq", ["raw-b"]), ("unadjusted", [])]:
            with self.subTest(adjustment=adjustment, raw_ids=raw_ids):
                other = Batch("b", SYMBOL, [bar()], raw_ids, {"adjustment": adjustment})
                with self.assertRaisesRegex(ValueError, "archive evidence"):
                    self.db.save_result(self.run, SYMBOL, batch("a", [bar()], "raw-a"),
                                        other, valid, DAY, DAY)
        for expected, checked in [([], [DAY]), ([DAY], [])]:
            with self.subTest(expected=expected, checked=checked):
                with self.assertRaisesRegex(ValueError, "both expected and checked"):
                    self.db.save_result(self.run, SYMBOL, batch("a", [bar()], "raw-a"),
                                        batch("b", [bar()], "raw-b"),
                                        CheckResult(verified=[bar()], expected_dates=expected, checked_dates=checked),
                                        DAY, DAY)
        self.assertEqual(self.rows("source_observation"), [])
        self.assertEqual(self.rows("daily_bar"), [])

    def checkpoint(self, start_day: int, end_day: int, status: str) -> None:
        # Fixture separate from save_result so overlapping checkpoint state can
        # model imported/resumed runs without exercising publication twice.
        with self.db._connection() as conn:
            conn.execute("""
                INSERT INTO task_checkpoint
                    (symbol, start_date, end_date, status, run_id,
                     expected_dates, checked_dates, verified_rows)
                VALUES (%s, %s, %s, %s, %s, '[]', '[]', 0)
                """, (SYMBOL, date(2026, 6, start_day), date(2026, 6, end_day), status, self.run))

    def test_incremental_start_unions_overlaps_but_never_skips_a_gap(self) -> None:
        self.assertEqual(self.db.next_start_dates([SYMBOL], DAY), {SYMBOL: DAY})
        self.checkpoint(3, 5, "VERIFIED")
        self.assertEqual(self.db.next_start_dates([SYMBOL], DAY)[SYMBOL], DAY)
        self.checkpoint(1, 3, "VERIFIED")
        self.checkpoint(7, 9, "VERIFIED")
        self.assertEqual(self.db.next_start_dates([SYMBOL], DAY)[SYMBOL], date(2026, 6, 6))
        self.checkpoint(6, 6, "VERIFIED")
        self.assertEqual(self.db.next_start_dates([SYMBOL], DAY)[SYMBOL], date(2026, 6, 10))

    def test_incremental_start_stops_at_pending_overlap_including_before_floor(self) -> None:
        self.checkpoint(1, 10, "VERIFIED")
        self.checkpoint(4, 5, "PENDING")
        self.assertEqual(self.db.next_start_dates([SYMBOL], DAY)[SYMBOL], date(2026, 6, 4))
        self.assertEqual(self.db.next_start_dates([SYMBOL], date(2026, 6, 5))[SYMBOL], date(2026, 6, 5))
        self.assertEqual(self.db.next_start_dates([SYMBOL], date(2026, 6, 6))[SYMBOL], date(2026, 6, 11))


if __name__ == "__main__":
    unittest.main()
