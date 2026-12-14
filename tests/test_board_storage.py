"""Sector storage validation and real PostgreSQL publication tests.

Set STOCK_INGEST_TEST_DSN to run transaction tests in an isolated schema.
No server is started or stopped and existing stock tables are never touched.
"""
from __future__ import annotations

import os
import re
import unittest
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus

from stock_ingest.board_storage import BoardDatabase
from stock_ingest.board_validation import verify_sector_bars


DSN = os.environ.get("STOCK_INGEST_TEST_DSN")
DAY = date(2026, 6, 1)
STAMP = datetime(2026, 6, 1, 2, 0, tzinfo=timezone.utc)
BOARD = {"source": "eastmoney", "board_type": "industry", "code": "BK1234",
         "name": "测试行业", "raw_ids": ["catalog-evidence"]}
MEMBERS = [{"symbol": "sh.600519", "name": "贵州茅台"},
           {"symbol": "sz.000001", "name": "平安银行"}]


def bar(day: date = DAY, close: str = "12.34") -> dict:
    return {"trade_date": day, "open": Decimal("12.00"), "high": Decimal("13.00"),
            "low": Decimal("11.00"), "close": Decimal(close),
            "volume": Decimal("123456"), "amount": None, "raw_ids": ["bar-evidence"]}


class BoardValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        # Validation must fail before a connection is attempted.
        self.db = BoardDatabase("host=invalid.invalid connect_timeout=1")

    def test_invalid_bars_never_connect_or_publish(self) -> None:
        bad_bars = [dict(bar(), close=Decimal("NaN")), dict(bar(), high=Decimal("Infinity")),
                    dict(bar(), low=Decimal("0")), dict(bar(), volume=Decimal("-1")),
                    dict(bar(), amount=Decimal("NaN")), dict(bar(), close=Decimal("14")),
                    dict(bar(), close=12.34), dict(bar(), raw_ids=[]),
                    dict(bar(), trade_date=DAY + timedelta(days=1)),
                    dict(bar(), trade_date=STAMP)]
        for invalid in bad_bars:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.db.save_bars(BOARD, [invalid], DAY, DAY)
        for invalid in ([], [bar(), bar()]):
            with self.subTest(rows=invalid), self.assertRaises(ValueError):
                self.db.save_bars(BOARD, invalid, DAY, DAY)
        with self.assertRaises(ValueError):
            self.db.save_bars(BOARD, [bar()], DAY, DAY - timedelta(days=1))

    def test_invalid_members_never_replace_snapshot(self) -> None:
        invalid_lists = [[], [MEMBERS[0], MEMBERS[0]],
                         [{"symbol": "600519", "name": "贵州茅台"}],
                         [{"symbol": "sh.600519", "name": ""}]]
        for invalid in invalid_lists:
            with self.subTest(members=invalid), self.assertRaises(ValueError):
                self.db.save_members(BOARD, invalid, STAMP, ["members-evidence"])
        with self.assertRaises(ValueError):
            self.db.save_members(BOARD, MEMBERS, STAMP.replace(tzinfo=None), ["evidence"])
        with self.assertRaises(ValueError):
            self.db.save_members(BOARD, MEMBERS, STAMP, [])

    def test_catalog_rejects_ambiguous_identity_and_observation(self) -> None:
        with self.assertRaises(ValueError):
            self.db.upsert_catalog([BOARD, BOARD], STAMP)
        with self.assertRaises(ValueError):
            self.db.upsert_catalog([dict(BOARD, code="")], STAMP)
        with self.assertRaises(ValueError):
            self.db.upsert_catalog([BOARD], STAMP.replace(tzinfo=None))


@unittest.skipUnless(DSN, "Set STOCK_INGEST_TEST_DSN for PostgreSQL integration tests")
class BoardStorageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.schema = "test_sector_" + uuid.uuid4().hex
        self.db = BoardDatabase(DSN, schema=self.schema)
        self.addCleanup(self.cleanup_database)
        self.db.init_schema()
        self.db.upsert_catalog([BOARD], STAMP)

    def cleanup_database(self) -> None:
        try:
            if not re.fullmatch(r"test_sector_[0-9a-f]{32}", self.schema):
                raise AssertionError("Refusing to drop a non-test schema")
            with self.db._connection() as conn:
                conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))
        finally:
            self.db.close()

    def rows(self, table: str) -> list[dict]:
        with self.db._connection() as conn:
            return conn.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(table))).fetchall()

    def test_reused_connection_is_idle_between_committed_operations(self) -> None:
        with self.db._connection() as conn:
            original = conn
            self.assertEqual(conn.info.transaction_status, TransactionStatus.INTRANS)
        self.assertEqual(original.info.transaction_status, TransactionStatus.IDLE)
        self.db.save_bars(BOARD, [bar()], DAY, DAY)
        self.assertEqual(original.info.transaction_status, TransactionStatus.IDLE)
        with self.db._connection() as conn:
            self.assertIs(conn, original)
            self.assertEqual(conn.execute("SHOW search_path").fetchone()["search_path"], self.schema)
            self.assertEqual(conn.execute("SELECT count(*) AS count FROM sector_daily_bar").fetchone()["count"], 1)
        self.assertEqual(original.info.transaction_status, TransactionStatus.IDLE)

    def test_schema_initialization_is_idempotent_and_does_not_create_stock_tables(self) -> None:
        self.db.init_schema()
        self.assertEqual(len(self.db.list_boards()), 1)
        with self.db._connection() as conn:
            self.assertIsNone(conn.execute("SELECT to_regclass('security') AS table_name").fetchone()["table_name"])

    def test_legacy_rows_migrate_as_single_source_without_changing_prices(self) -> None:
        self.db.save_bars(BOARD, [bar()], DAY, DAY)
        with self.db._connection() as conn:
            conn.execute("ALTER TABLE sector_daily_bar DROP COLUMN quality")
        self.db.init_schema()
        self.db.init_schema()
        row = self.rows("sector_daily_bar")[0]
        self.assertEqual(row["close"], Decimal("12.34"))
        self.assertEqual(row["quality"], {"status": "single_source", "close_status": "single_source", "legacy": True,
                                         "price_fields": ["open", "high", "low", "close"], "close_only": False})

    def test_legacy_not_null_migration_allows_only_real_close_only_rows(self) -> None:
        self.db.save_bars(BOARD, [bar()], DAY, DAY)
        with self.db._connection() as conn:
            conn.execute("ALTER TABLE sector_daily_bar ALTER COLUMN open SET NOT NULL, "
                         "ALTER COLUMN high SET NOT NULL, ALTER COLUMN low SET NOT NULL")
            conn.execute("ALTER TABLE sector_daily_bar DROP CONSTRAINT sector_daily_bar_price_fields_check")
        self.db.init_schema()
        self.db.init_schema()
        following = DAY + timedelta(days=1)
        self.db.save_bars(BOARD, [{"trade_date": following, "close": Decimal("1566.67"),
                                    "raw_ids": ["analysis-close"]}], following, following)
        rows = sorted(self.rows("sector_daily_bar"), key=lambda row: row["trade_date"])
        self.assertEqual(rows[0]["close"], Decimal("12.34"))
        self.assertEqual((rows[1]["open"], rows[1]["high"], rows[1]["low"]), (None, None, None))
        self.assertEqual(rows[1]["quality"]["price_fields"], ["close"])
        self.assertTrue(rows[1]["quality"]["close_only"])
        for assignment in ("open=1560", "close=0", "close='NaN'", "close='Infinity'"):
            with self.subTest(assignment=assignment), self.assertRaises(psycopg.errors.CheckViolation):
                with self.db._connection() as conn:
                    conn.execute("UPDATE sector_daily_bar SET " + assignment + " WHERE trade_date=%s", (following,))

    def test_partial_catalog_does_not_delete_other_types_or_sources(self) -> None:
        concept = dict(BOARD, board_type="concept", name="测试概念")
        other_source = dict(BOARD, source="ths", name="另一个定义")
        self.db.upsert_catalog([concept, other_source], STAMP)
        self.db.upsert_catalog([dict(BOARD, name="新名字")], STAMP + timedelta(hours=1))
        self.db.upsert_catalog([], STAMP + timedelta(hours=2))
        self.assertEqual(len(self.db.list_boards()), 3)
        self.assertEqual(self.db.list_boards("eastmoney", ["concept"])[0]["name"], "测试概念")
        self.assertEqual(self.db.list_boards("ths")[0]["name"], "另一个定义")
        self.assertEqual(self.db.list_boards(board_types=[]), [])

    def test_late_old_catalog_response_does_not_revert_latest_name(self) -> None:
        self.db.upsert_catalog([dict(BOARD, name="最新名称")], STAMP + timedelta(hours=1))
        self.db.upsert_catalog([dict(BOARD, name="旧名称")], STAMP - timedelta(hours=1))
        latest = self.db.list_boards()[0]
        self.assertEqual(latest["name"], "最新名称")
        self.assertEqual(latest["first_observed_at"], STAMP - timedelta(hours=1))
        self.assertEqual(latest["last_observed_at"], STAMP + timedelta(hours=1))

    def test_bars_replay_revise_and_keep_source_and_category_isolation(self) -> None:
        other_source = dict(BOARD, source="ths")
        other_type = dict(BOARD, board_type="concept")
        self.db.upsert_catalog([other_source, other_type], STAMP)
        for target, close in ((BOARD, "12.34"), (other_source, "12.35"), (other_type, "12.36")):
            self.assertEqual(self.db.save_bars(target, [bar(close=close)], DAY, DAY), 1)
        self.db.save_bars(BOARD, [bar(close="12.37")], DAY, DAY)
        rows = self.rows("sector_daily_bar")
        self.assertEqual(len(rows), 3)
        self.assertEqual({(row["source"], row["board_type"]): row["close"] for row in rows},
                         {("eastmoney", "industry"): Decimal("12.37"),
                          ("ths", "industry"): Decimal("12.35"),
                          ("eastmoney", "concept"): Decimal("12.36")})
        self.assertEqual(rows[0]["raw_ids"], ["bar-evidence"])
        self.assertEqual(len(self.db.bar_windows(BOARD)), 1)
        self.assertEqual(self.db.latest_bar_date(BOARD), DAY)
        self.assertTrue(all(row["quality"]["status"] == "single_source" for row in rows))

    def test_quality_observations_replay_and_conflict_history_are_preserved(self) -> None:
        peer = {**BOARD, "channel": "second_endpoint", "source_family": BOARD["source"],
                "rows": [{"trade_date": DAY, "close": Decimal("12.34"), "raw_ids": ["peer"]}]}
        rows = verify_sector_bars(BOARD, [bar()], [peer])
        self.db.save_bars(BOARD, rows, DAY, DAY)
        self.db.save_bars(BOARD, rows, DAY, DAY)
        self.assertEqual(len(self.rows("sector_bar_observation")), 2)
        self.assertEqual(self.rows("sector_daily_bar")[0]["quality"]["status"], "publisher_consistent")
        peer["rows"][0]["close"] = Decimal("12.35")
        peer["rows"][0]["raw_ids"] = ["peer-revision"]
        self.db.save_bars(BOARD, verify_sector_bars(BOARD, [bar()], [peer]), DAY, DAY)
        self.assertEqual(len(self.rows("sector_bar_observation")), 3)
        self.assertEqual(self.rows("sector_daily_bar")[0]["quality"]["status"], "conflict")

    def test_max_date_does_not_invent_completed_older_windows(self) -> None:
        recent = date(2026, 6, 1)
        self.db.save_bars(BOARD, [bar(recent)], date(2026, 1, 1), date(2026, 12, 31))
        self.assertEqual(self.db.bar_windows(BOARD), [{"requested_start": date(2026, 1, 1),
                                                     "requested_end": date(2026, 12, 31), "row_count": 1}])
        with self.assertRaises(ValueError):
            self.db.save_bars(BOARD, [], date(2025, 1, 1), date(2025, 12, 31))
        self.assertEqual(len(self.db.bar_windows(BOARD)), 1)

    def test_database_error_rolls_back_all_bars_and_window(self) -> None:
        self.db.save_bars(BOARD, [bar()], DAY, DAY)
        with self.db._connection() as conn:
            conn.execute("ALTER TABLE sector_daily_bar ADD CHECK (close <> 13)")
        next_day = DAY + timedelta(days=1)
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.db.save_bars(BOARD, [bar(close="12.50"), bar(next_day, "13")], DAY, next_day)
        self.assertEqual(self.rows("sector_daily_bar")[0]["close"], Decimal("12.34"))
        self.assertEqual(len(self.rows("sector_daily_bar")), 1)
        self.assertEqual(self.db.bar_windows(BOARD)[0]["requested_end"], DAY)
        self.assertEqual(len(self.rows("sector_bar_observation")), 1)

    def test_members_replay_content_hash_and_multiple_same_day_observations(self) -> None:
        original = self.db.save_members(BOARD, MEMBERS, STAMP, ["members-1"])
        replay = self.db.save_members(BOARD, list(reversed(MEMBERS)), STAMP, ["members-1"])
        self.assertEqual(replay, original)
        later = STAMP + timedelta(hours=1)
        second = self.db.save_members(BOARD, MEMBERS[:1], later, ["members-2"])
        self.assertNotEqual(original, second)
        self.assertEqual(len(self.rows("sector_member_snapshot")), 2)
        self.assertIsNone(self.db.observed_members(BOARD, STAMP - timedelta(seconds=1)))
        self.assertEqual(self.db.observed_members(BOARD, STAMP)["members"], MEMBERS)
        latest = self.db.observed_members(BOARD)
        self.assertEqual(latest["members"], MEMBERS[:1])
        self.assertEqual(latest["observed_at"], later)
        self.assertEqual(latest["history_basis"], "observation_time")
        self.assertEqual(latest["raw_ids"], ["members-2"])

    def test_members_same_content_later_observation_and_returning_composition_are_retained(self) -> None:
        self.db.save_members(BOARD, MEMBERS, STAMP, ["first"])
        self.db.save_members(BOARD, MEMBERS, STAMP + timedelta(hours=1), ["same"])
        self.db.save_members(BOARD, MEMBERS[:1], STAMP + timedelta(hours=2), ["changed"])
        self.db.save_members(BOARD, MEMBERS, STAMP + timedelta(hours=3), ["returned"])
        self.assertEqual(len(self.rows("sector_member_snapshot")), 4)
        self.assertEqual(self.db.observed_members(BOARD)["members"], MEMBERS)

    def test_failed_empty_or_conflicting_members_preserve_previous_publication(self) -> None:
        original = self.db.save_members(BOARD, MEMBERS, STAMP, ["first"])
        with self.assertRaises(ValueError):
            self.db.save_members(BOARD, [], STAMP + timedelta(hours=1), ["empty"])
        with self.assertRaisesRegex(ValueError, "different members"):
            self.db.save_members(BOARD, MEMBERS[:1], STAMP, ["conflict"])
        self.assertEqual(self.db.observed_members(BOARD)["snapshot_id"], original)
        self.assertEqual(len(self.rows("sector_member_snapshot")), 1)

    def test_database_failure_cannot_publish_partial_members_snapshot(self) -> None:
        original = self.db.save_members(BOARD, MEMBERS, STAMP, ["first"])
        with self.db._connection() as conn:
            conn.execute("ALTER TABLE sector_member ADD CHECK (name <> 'BLOCKED')")
        invalid = [MEMBERS[0], {"symbol": "sz.000002", "name": "BLOCKED"}]
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.db.save_members(BOARD, invalid, STAMP + timedelta(hours=1), ["partial"])
        self.assertEqual(self.db.observed_members(BOARD)["snapshot_id"], original)
        self.assertEqual(len(self.rows("sector_member_snapshot")), 1)
        self.assertEqual(len(self.rows("sector_member")), 2)

    def test_members_are_isolated_and_timestamps_normalize_to_utc(self) -> None:
        other = dict(BOARD, source="ths")
        self.db.upsert_catalog([other], STAMP)
        local_stamp = STAMP.astimezone(timezone(timedelta(hours=8)))
        self.db.save_members(BOARD, MEMBERS, local_stamp, ["a"])
        self.db.save_members(other, MEMBERS[:1], STAMP, ["b"])
        self.assertEqual(self.db.observed_members(BOARD)["members"], MEMBERS)
        self.assertEqual(self.db.observed_members(other)["members"], MEMBERS[:1])
        self.assertEqual(self.db.observed_members(BOARD)["observed_at"], STAMP)

    def test_failure_state_preserves_success_time_and_history_for_retry(self) -> None:
        self.db.record_status(BOARD, "members", "success", {"count": 2})
        succeeded = self.db.status(BOARD, "members")
        self.db.record_status(BOARD, "members", "failed", {"error": "source timeout"})
        state = self.db.status(BOARD, "members")
        self.assertEqual(state["status"], "FAILED")
        self.assertEqual(state["attempts"], 2)
        self.assertEqual(state["last_success_at"], succeeded["last_success_at"])
        self.assertEqual(len(self.rows("sector_sync_run")), 2)
        self.assertEqual(len(self.db.summary()["failed_tasks"]), 1)
        self.db.record_status(BOARD, "members", "SUCCESS", {"count": 2})
        self.assertEqual(self.db.summary()["failed_tasks"], [])

    def test_status_can_record_catalog_failure_before_board_exists(self) -> None:
        missing = {"source": "ths", "board_type": "concept", "code": "__catalog__"}
        self.db.record_status(missing, "catalog", "FAILED", {"error": "network"})
        self.assertEqual(self.db.status(missing, "catalog")["status"], "FAILED")
        self.assertEqual(len(self.db.list_boards()), 1)

    def test_advisory_lock_excludes_other_session_and_releases_on_exception(self) -> None:
        with self.assertRaisesRegex(ValueError, "test interruption"):
            with self.db.advisory_lock():
                with self.assertRaisesRegex(RuntimeError, "already running"):
                    with self.db.advisory_lock():
                        self.fail("Second session must not acquire the same lock")
                raise ValueError("test interruption")
        with self.db.advisory_lock():
            pass


if __name__ == "__main__":
    unittest.main()
