"""Refresh current stock F10 affiliations without joining the price collector lock.

Examples: python -m stock_ingest.stock_tags_cli --config config.json sw-names
          python -m stock_ingest.stock_tags_cli --config config.json ths --symbols sz.300750
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import Config
from .metadata import SW_DICTIONARY_URL, _industry_dictionary
from .stock_tags import SCOPES, ThsStockTags
from .storage import Database
from .transport import SourceError, Transport


def backfill_sw_names(db, raw_dir: Path) -> dict:
    reports = []
    for raw_id in sorted(db.industry_name_raw_ids()):
        if not re.fullmatch(r'[a-f0-9]{32}', raw_id):
            raise ValueError('Invalid archived industry evidence identifier')
        metadata = json.loads((raw_dir / f'{raw_id}.json').read_text(encoding='utf-8'))
        if metadata.get('url') != SW_DICTIONARY_URL:
            continue
        body = (raw_dir / f'{raw_id}.bin').read_bytes()
        if (metadata.get('http_status') != 200 or metadata.get('raw_id') != raw_id
                or hashlib.sha256(body).hexdigest() != metadata.get('sha256')):
            raise ValueError('Industry dictionary archive failed integrity validation')
        dictionary = _industry_dictionary(body)
        reports.append({'raw_id': raw_id, 'sha256': metadata['sha256'], 'dictionary_leaves': len(dictionary),
                        'updated_rows': db.backfill_industry_names(dictionary, raw_id)})
    return {'action': 'sw-names', 'dictionaries': reports,
            'updated_rows': sum(row['updated_rows'] for row in reports)}


def collect_ths(db, transport, symbols, *, kind='both', fresh_hours=24, emit=None) -> dict:
    securities = db.get_securities(symbols)
    found = {security.symbol for security in securities}
    if symbols is not None and found != set(symbols):
        raise ValueError('Requested symbols must already exist in the security master')
    kinds = ['industry', 'concept'] if kind == 'both' else [kind]
    cutoff = datetime.now(timezone.utc) - timedelta(hours=fresh_hours)
    with db._connection(read_only=True) as conn:
        rows = conn.execute("""
            SELECT symbol, coverage_scope, max(observed_at) AS observed_at
            FROM stock_sector_tag_snapshot WHERE source = 'ths' AND status = 'complete'
            AND symbol = ANY(%s) GROUP BY symbol, coverage_scope
            """, (sorted(found),)).fetchall()
    fresh = {(row['symbol'], row['coverage_scope']) for row in rows if row['observed_at'] >= cutoff}
    provider = ThsStockTags(transport)
    results = []
    for security in securities:
        for current_kind in kinds:
            if fresh_hours > 0 and (security.symbol, SCOPES[current_kind]) in fresh:
                row = {'symbol': security.symbol, 'kind': current_kind, 'status': 'skipped_fresh'}
            else:
                try:
                    snapshot = provider.fetch(security.symbol, current_kind)
                    identity = db.save_stock_sector_tags(snapshot)
                    row = {'symbol': security.symbol, 'kind': current_kind, 'status': 'complete',
                           'snapshot_id': identity, 'tag_count': len(snapshot['tags']),
                           'observed_at': snapshot['observed_at'].isoformat(), 'raw_ids': snapshot['raw_ids']}
                except Exception as error:
                    # Never leak configuration/DSN in errors; archived HTTP data
                    # has its own evidence pointer. No implicit retry on denial.
                    row = {'symbol': security.symbol, 'kind': current_kind, 'status': 'failed',
                           'error_type': type(error).__name__, 'raw_id': getattr(error, 'raw_id', None),
                           'http_status': getattr(error, 'http_status', None)}
                    results.append(row)
                    if emit:
                        emit(row)
                    if isinstance(error, SourceError) and error.http_status in {401, 403, 429}:
                        return {'action': 'ths', 'blocked': True, 'results': results}
                    # Database/connection failures must not trigger more HTTP work.
                    if not isinstance(error, (ValueError, SourceError)):
                        return {'action': 'ths', 'blocked': False, 'stopped': True, 'results': results}
                    continue
            results.append(row)
            if emit:
                emit(row)
    return {'action': 'ths', 'blocked': False, 'results': results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('config.json'))
    parser.add_argument('--report', type=Path)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('sw-names', help='Fill missing names only from each row\'s archived official dictionary')
    ths = commands.add_parser('ths', help='Observe current stock F10 labels')
    selection = ths.add_mutually_exclusive_group(required=True)
    selection.add_argument('--symbols', nargs='+')
    selection.add_argument('--all-listed', action='store_true')
    ths.add_argument('--kind', choices=['both', 'industry', 'concept'], default='both')
    ths.add_argument('--fresh-hours', type=float, default=24)
    args = parser.parse_args(argv)
    if args.command == 'ths' and args.fresh_hours < 0:
        parser.error('--fresh-hours must be nonnegative')
    config = Config.load(args.config)
    db = Database(config.database_dsn)
    transport = None
    try:
        db.init_schema()
        if args.command == 'sw-names':
            summary = backfill_sw_names(db, config.data_dir / 'raw')
        else:
            transport = Transport(config.data_dir, max(1, config.post_request_delay_seconds),
                                  config.request_timeout_seconds, config.http_proxy_mode)
            summary = collect_ths(db, transport, args.symbols, kind=args.kind, fresh_hours=args.fresh_hours,
                                  emit=lambda row: print(json.dumps(row, ensure_ascii=False), flush=True))
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        print(json.dumps(summary, ensure_ascii=False), flush=True)
        return int(any(row['status'] == 'failed' for row in summary.get('results', [])))
    except Exception as error:
        print(json.dumps({'status': 'failed', 'error_type': type(error).__name__}), flush=True)
        return 1
    finally:
        if transport is not None:
            transport.close()
        db.close()


if __name__ == '__main__':
    raise SystemExit(main())
