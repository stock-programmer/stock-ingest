"""Small PostgreSQL publication/migration test; only a UUID test schema."""
import copy
import os
import re
import unittest
import uuid
from datetime import date, datetime, timezone
from unittest.mock import patch

import psycopg
from psycopg import sql

from stock_ingest.models import Industry, Security
from stock_ingest.stock_tags import parse_concept_tags, parse_industry_tags
from stock_ingest.storage import Database
from tests.test_stock_tags import concepts, industry


@unittest.skipUnless(os.environ.get('STOCK_INGEST_TEST_DSN'), 'Isolated PostgreSQL opt-in')
class StockTagStorageTests(unittest.TestCase):
    def setUp(self):
        self.schema = 'test_stock_tags_' + uuid.uuid4().hex
        self.db = Database(os.environ['STOCK_INGEST_TEST_DSN'], schema=self.schema)
        self.addCleanup(self.cleanup_schema)
        print('Isolated schema:', self.schema, flush=True)
        self.db.init_schema()
        self.db.upsert_securities([Security('sz.300750', '宁德时代')])

    def cleanup_schema(self):
        if not re.fullmatch(r'test_stock_tags_[0-9a-f]{32}', self.schema):
            raise AssertionError('Unsafe test schema')
        try:
            with self.db._connection() as conn:
                conn.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(self.schema)))
        finally:
            self.db.close()

    def test_migration_evidence_bound_backfill_and_atomic_snapshot(self):
        # Simulate the actual legacy table, then migrate twice.
        with self.db._connection() as conn:
            conn.execute('ALTER TABLE stock_industry DROP COLUMN l3_name')
        self.db.init_schema()
        self.db.init_schema()
        self.db.upsert_industries([
            Industry('sz.300750', date(2026, 10, 9), l1_code='630000', l2_code='630700',
                     l3_code='630701', status='mapped', raw_ids=('a' * 32,)),
            Industry('sz.300750', date(2026, 10, 10), l1_code='630000', l2_code='630700',
                     l3_code='630701', status='mapped', raw_ids=('b' * 32,))])
        dictionary = {'630701': ('630000', '电力设备', '630700', '电池', '锂电池')}
        self.assertEqual(self.db.backfill_industry_names(dictionary, 'a' * 32), 1)
        with self.db._connection() as conn:
            rows = conn.execute('SELECT as_of,l3_code,l3_name FROM stock_industry ORDER BY as_of').fetchall()
        self.assertEqual([row['l3_name'] for row in rows], ['锂电池', None])
        self.assertTrue(all(row['l3_code'] == '630701' for row in rows))
        now = datetime(2026, 10, 11, 9, tzinfo=timezone.utc)
        regular = parse_concept_tags(concepts(), 'sz.300750', 'c' * 32, now)
        classification = parse_industry_tags(industry(), 'sz.300750', 'd' * 32, now)
        first = self.db.save_stock_sector_tags(regular)
        self.assertEqual(first, self.db.save_stock_sector_tags(regular))
        self.db.save_stock_sector_tags(classification)
        changed = copy.deepcopy(regular)
        changed['tags'][0]['name'] = '变化'
        with self.assertRaises(psycopg.errors.UniqueViolation):
            self.db.save_stock_sector_tags(changed)
        # Cause a database-side child failure after inserting a fresh parent.
        failed = copy.deepcopy(regular)
        failed['observed_at'] = now.replace(hour=10)
        failed['tags'][0]['name'] = ''
        with patch('stock_ingest.stock_tags.validate_snapshot'), self.assertRaises(psycopg.errors.CheckViolation):
            self.db.save_stock_sector_tags(failed)
        with self.db._connection() as conn:
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM stock_sector_tag_snapshot').fetchone()['n'], 2)
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM stock_sector_tag').fetchone()['n'], 4)
        self.assertEqual(self.db._shared_connection.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)


if __name__ == '__main__':
    unittest.main()
