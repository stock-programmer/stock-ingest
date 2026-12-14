import copy
import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

from stock_ingest.metadata import SW_DICTIONARY_URL
from stock_ingest.stock_tags import (StockTagError, ThsStockTags, parse_concept_tags,
                                     parse_industry_tags, validate_snapshot)
from stock_ingest.stock_tags_cli import backfill_sw_names, collect_ths
from stock_ingest.models import Security
from stock_ingest.transport import SourceError
from tests.test_metadata import dictionary

NOW = datetime(2026, 10, 11, 8, tzinfo=timezone.utc)


def page(content, kind='concept', symbol='300750', exchange='深圳证券交易所'):
    return (f'<html><head><meta charset="utf-8"></head><body>'
            f'<input id="stockCode" value="{symbol}"><input id="stockName" value="宁德时代">'
            f'<input id="F002" value="{exchange}"><input id="catecode" value="{kind}">'
            f'{content}</body></html>').encode()


def concepts(code='885710', extra=''):
    return page('<div id="concept"><h2>常规概念</h2><table class="gnContent">'
                '<tr><th>序号</th><th>概念名称</th></tr>'
                f'<tr><td>1</td><td class="gnName" clid="{code}">锂电池概念</td></tr>'
                '<tr class="extend_content"><td>来源说明</td></tr>'
                f'{extra}</table></div><td class="gnStockList" cid="301207">磷酸铁锂</td>')


def industry(parent='电力设备 -- 电池', leaf='锂电池'):
    return page('<div id="fieldstatus"><h2>行业地位</h2>'
                f'<p class="threecate">三级行业分类：<span>电力设备 -- 电池 -- {leaf} （共<strong>34</strong>家）</span></p>'
                f'<p class="threecate">二级行业分类：<span>{parent} （共<strong>115</strong>家）</span></p>'
                '<div>报告期2026-06-30</div></div>', kind='field')


class StockTagParserTests(unittest.TestCase):
    def test_real_index_codes_only_and_explicit_observation_scope(self):
        result = parse_concept_tags(concepts('886075'), 'sz.300750', 'raw', NOW)
        self.assertEqual(result['tags'], [{'namespace': 'ths_index', 'tag_type': 'concept',
                                         'code': '886075.TI', 'name': '锂电池概念'}])
        self.assertEqual(result['coverage_scope'], 'f10_regular_concepts')
        self.assertEqual(result['observed_at'], NOW)
        self.assertIn('excluded_other_or_emerging_labels=1', result['detail'])

    def test_industry_keys_preserve_full_real_name_path_and_observation_time(self):
        result = parse_industry_tags(industry(), 'sz.300750', 'raw', NOW)
        self.assertEqual([tag['name'] for tag in result['tags']], ['电力设备', '电池', '锂电池'])
        self.assertEqual(result['tags'][1]['code'], '["电力设备","电池"]')
        self.assertTrue(all(tag['namespace'] == 'ths_f10_industry' for tag in result['tags']))
        self.assertEqual(result['observed_at'], NOW)
        self.assertIn('not index codes', result['detail'])

    def test_foreign_stock_exchange_page_and_truncation_are_rejected(self):
        for body in [concepts().replace(b'300750', b'300014'),
                     concepts().replace('深圳证券交易所'.encode(), '上海证券交易所'.encode()),
                     concepts().replace(b'value="concept"', b'value="field"'), concepts()[:-7]]:
            with self.subTest(body=body[:20]), self.assertRaises(StockTagError):
                parse_concept_tags(body, 'sz.300750', 'raw', NOW)

    def test_bad_index_duplicates_and_sequence_cannot_publish(self):
        for body in [concepts('301207'), concepts().replace(b'clid=', b'cid='),
                     concepts(extra='<tr><td>2</td><td class="gnName" clid="885710">重复</td></tr>'),
                     concepts().replace(b'<td>1</td>', b'<td>2</td>')]:
            with self.subTest(body=body[:20]), self.assertRaises(StockTagError):
                parse_concept_tags(body, 'sz.300750', 'raw', NOW)

    def test_empty_missing_or_inconsistent_hierarchy_does_not_clear_old(self):
        for body in [industry(parent='其他 -- 电池'), industry(leaf=''),
                     industry().replace('二级行业分类'.encode(), '未知行业分类'.encode())]:
            with self.assertRaises(StockTagError):
                parse_industry_tags(body, 'sz.300750', 'raw', NOW)
        with self.assertRaises(StockTagError):
            parse_concept_tags(page('<div id="concept"><h2>常规概念</h2><table class="gnContent"></table></div>'),
                               'sz.300750', 'raw', NOW)

    def test_publication_rechecks_scope_evidence_and_hierarchy(self):
        snapshot = parse_industry_tags(industry(), 'sz.300750', 'raw', NOW)
        bad_values = [{'raw_ids': []}, {'observed_at': NOW.replace(tzinfo=None)},
                      {'tags': snapshot['tags'][:2]}, {'coverage_scope': 'f10_regular_concepts'}]
        for change in bad_values:
            with self.assertRaises(StockTagError):
                validate_snapshot(snapshot | change)
        changed = copy.deepcopy(snapshot)
        changed['tags'][1]['code'] = '["其他","电池"]'
        with self.assertRaises(StockTagError):
            validate_snapshot(changed)

    def test_denial_stops_future_requests_without_retry(self):
        for status in (401, 403, 429):
            transport = Mock()
            transport.get.side_effect = SourceError('denied', 'raw', status)
            provider = ThsStockTags(transport)
            for _ in range(2):
                with self.assertRaises(SourceError):
                    provider.fetch('sz.300750', 'industry')
            self.assertEqual(transport.get.call_count, 1)

    def test_collector_stops_whole_batch_on_access_denial(self):
        db = Mock()
        db.get_securities.return_value = [Security('sz.300750', '宁德时代'), Security('sz.300014', '亿纬锂能')]
        conn = Mock()
        conn.execute.return_value.fetchall.return_value = []
        from contextlib import nullcontext
        db._connection.return_value = nullcontext(conn)
        transport = Mock()
        transport.get.side_effect = SourceError('denied', 'raw', 401)
        result = collect_ths(db, transport, None)
        self.assertTrue(result['blocked'])
        self.assertEqual(transport.get.call_count, 1)
        db.save_stock_sector_tags.assert_not_called()

    def test_backfill_reads_only_original_verified_dictionary_evidence(self):
        raw_id = 'a' * 32
        db = Mock()
        db.industry_name_raw_ids.return_value = [raw_id]
        db.backfill_industry_names.return_value = 7
        body = dictionary()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / f'{raw_id}.bin').write_bytes(body)
            metadata = {'raw_id': raw_id, 'url': SW_DICTIONARY_URL, 'http_status': 200,
                        'sha256': hashlib.sha256(body).hexdigest()}
            (root / f'{raw_id}.json').write_text(json.dumps(metadata))
            self.assertEqual(backfill_sw_names(db, root)['updated_rows'], 7)
            self.assertEqual(db.backfill_industry_names.call_args.args[0]['990002'][-1], '股份制银行Ⅲ')
            (root / f'{raw_id}.bin').write_bytes(body + b'changed')
            with self.assertRaisesRegex(ValueError, 'integrity'):
                backfill_sw_names(db, root)


if __name__ == '__main__':
    unittest.main()
