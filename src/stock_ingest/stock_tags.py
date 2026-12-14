"""Strict observations of public THS stock F10 labels, not index membership.

Industry names form their own path namespace. Only explicit ``clid`` values
identify published concept indexes; unrelated ``cid`` values never become codes.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone

from .board_ths_public import _HTML
from .transport import SourceError


class StockTagError(ValueError):
    pass


EXCHANGES = {'sh': '上海证券交易所', 'sz': '深圳证券交易所', 'bj': '北京证券交易所'}
SCOPES = {'industry': 'f10_industry', 'concept': 'f10_regular_concepts'}


def _text(value):
    return ' '.join(value.split())


def _input(document, key):
    nodes = document.find('input', id=key)
    if len(nodes) != 1 or not nodes[0].attrs.get('value'):
        raise StockTagError(f'Missing or duplicate F10 {key}')
    return _text(nodes[0].attrs['value'])


def _document(body, symbol, page):
    if not re.fullmatch(r'(sh|sz|bj)\.\d{6}', symbol):
        raise StockTagError('An exchange-qualified stock symbol is required')
    if not re.search(rb'</body\s*>', body, re.I) or not re.search(rb'</html\s*>', body, re.I):
        raise StockTagError('Truncated F10 page')
    document = _HTML(body).root
    if (_input(document, 'stockCode') != symbol[3:]
            or _input(document, 'F002') != EXCHANGES[symbol[:2]]
            or _input(document, 'catecode') != page):
        raise StockTagError('F10 stock, exchange or page identity mismatch')
    _input(document, 'stockName')
    return document


def _snapshot(symbol, scope, observed_at, raw_id, tags, detail):
    result = {'symbol': symbol, 'source': 'ths', 'observed_at': observed_at,
              'status': 'complete', 'coverage_scope': scope, 'raw_ids': [raw_id],
              'tags': tags, 'detail': detail}
    validate_snapshot(result)
    return result


def parse_concept_tags(body: bytes, symbol: str, raw_id: str, observed_at: datetime) -> dict:
    document = _document(body, symbol, 'concept')
    scopes = document.find('div', id='concept')
    if len(scopes) != 1 or [_text(n.text) for n in scopes[0].find('h2')] != ['常规概念']:
        raise StockTagError('Missing or ambiguous regular concept scope')
    tables = scopes[0].find('table', **{'class': 'gnContent'})
    if len(tables) != 1:
        raise StockTagError('Missing or ambiguous regular concept table')
    tags = []
    for row in tables[0].find('tr'):
        if 'extend_content' in row.attrs.get('class', '').split():
            continue
        cells = [node for node in row.children if getattr(node, 'tag', None) == 'td']
        if not cells:
            continue
        names = row.find('td', **{'class': 'gnName'})
        if len(names) != 1 or _text(cells[0].text) != str(len(tags) + 1):
            raise StockTagError('Incomplete or malformed regular concept rows')
        code = names[0].attrs.get('clid', '')
        if not re.fullmatch(r'88\d{4}', code):
            raise StockTagError('Concept lacks an explicit published index code')
        tags.append({'namespace': 'ths_index', 'tag_type': 'concept',
                     'code': code + '.TI', 'name': _text(names[0].text)})
    excluded = len(document.find('td', **{'class': 'gnStockList'}))
    return _snapshot(symbol, SCOPES['concept'], observed_at, raw_id, tags,
                     f'Current single-stock F10 regular concepts only; not complete index membership; '
                     f'excluded_other_or_emerging_labels={excluded}; not historical reconstruction')


def parse_industry_tags(body: bytes, symbol: str, raw_id: str, observed_at: datetime) -> dict:
    document = _document(body, symbol, 'field')
    scopes = document.find('div', id='fieldstatus')
    if len(scopes) != 1:
        raise StockTagError('Missing or ambiguous F10 industry scope')
    paths = {}
    for paragraph in scopes[0].find('p', **{'class': 'threecate'}):
        match = re.fullmatch(r'([二三])级行业分类\s*[：:]\s*(.*?)\s*[（(]共\s*([1-9]\d*)\s*家[）)]',
                             _text(paragraph.text))
        if not match:
            raise StockTagError('Malformed F10 industry path')
        level = 2 if match[1] == '二' else 3
        path = [_text(part) for part in match[2].split('--')]
        if level in paths or len(path) != level or any(not value for value in path):
            raise StockTagError('Ambiguous F10 industry path')
        paths[level] = path
    if set(paths) != {2, 3} or paths[2] != paths[3][:2]:
        raise StockTagError('F10 level 2 and level 3 industry paths do not agree')
    tags = [{'namespace': 'ths_f10_industry', 'tag_type': f'industry_l{level}',
             'code': json.dumps(paths[3][:level], ensure_ascii=False, separators=(',', ':')),
             'name': paths[3][level - 1]} for level in (1, 2, 3)]
    return _snapshot(symbol, SCOPES['industry'], observed_at, raw_id, tags,
                     'Current F10 industry name paths; names are original classification keys, not index codes; '
                     'financial comparison report dates do not date membership; not historical reconstruction')


def validate_snapshot(snapshot: dict) -> None:
    if not re.fullmatch(r'(sh|sz|bj)\.\d{6}', snapshot.get('symbol', '')):
        raise StockTagError('Invalid snapshot stock symbol')
    observed = snapshot.get('observed_at')
    if not isinstance(observed, datetime) or observed.tzinfo is None or observed.utcoffset() is None:
        raise StockTagError('Snapshot observation must have a timezone')
    if (snapshot.get('source') != 'ths' or snapshot.get('status') != 'complete'
            or snapshot.get('coverage_scope') not in SCOPES.values()):
        raise StockTagError('Unsupported snapshot scope or source')
    if (not isinstance(snapshot.get('raw_ids'), list) or not snapshot['raw_ids']
            or not all(isinstance(value, str) and value for value in snapshot['raw_ids'])
            or not isinstance(snapshot.get('detail'), str) or not snapshot['detail'].strip()):
        raise StockTagError('Snapshot must retain source evidence and scope detail')
    tags = snapshot.get('tags')
    if not isinstance(tags, list) or not tags:
        raise StockTagError('An empty or unavailable F10 page cannot clear prior tags')
    seen = set()
    for tag in tags:
        if not isinstance(tag, dict) or not isinstance(tag.get('name'), str) or not tag['name'].strip():
            raise StockTagError('Invalid tag name')
        key = (tag.get('namespace'), tag.get('tag_type'), tag.get('code'))
        if not all(isinstance(value, str) for value in key) or key in seen:
            raise StockTagError('Invalid or duplicate tag identity')
        seen.add(key)
        if snapshot['coverage_scope'] == SCOPES['concept']:
            if key[:2] != ('ths_index', 'concept') or not re.fullmatch(r'88\d{4}\.TI', key[2]):
                raise StockTagError('Concept requires explicit index identity')
        else:
            if key[0] != 'ths_f10_industry' or key[1] not in {'industry_l1', 'industry_l2', 'industry_l3'}:
                raise StockTagError('Industry paths must use a separate classification namespace')
            try:
                path = json.loads(key[2])
            except ValueError:
                raise StockTagError('Invalid industry path key') from None
            if (not isinstance(path, list) or len(path) != int(key[1][-1])
                    or not all(isinstance(value, str) and value.strip() for value in path)
                    or path[-1] != tag['name']
                    or json.dumps(path, ensure_ascii=False, separators=(',', ':')) != key[2]):
                raise StockTagError('Industry path key and name differ')
    if snapshot['coverage_scope'] == SCOPES['industry']:
        paths = {tag['tag_type']: json.loads(tag['code']) for tag in tags}
        if (len(tags) != 3 or set(paths) != {'industry_l1', 'industry_l2', 'industry_l3'}
                or paths['industry_l1'] != paths['industry_l3'][:1]
                or paths['industry_l2'] != paths['industry_l3'][:2]):
            raise StockTagError('Industry hierarchy is incomplete or contradictory')


class ThsStockTags:
    def __init__(self, transport):
        self.transport = transport
        self.blocked_status = None

    def fetch(self, symbol: str, kind: str) -> dict:
        if kind not in SCOPES or not re.fullmatch(r'(sh|sz|bj)\.\d{6}', symbol):
            raise StockTagError('Unsupported stock tag request')
        if self.blocked_status is not None:
            raise SourceError('THS denied this run; no further requests', http_status=self.blocked_status)
        page = 'field' if kind == 'industry' else 'concept'
        try:
            body, raw_id = self.transport.get(f'https://basic.10jqka.com.cn/{symbol[3:]}/{page}.html',
                                            headers={'Referer': 'https://basic.10jqka.com.cn/'})
        except SourceError as error:
            if error.http_status in {401, 403, 429}:
                self.blocked_status = error.http_status
            raise
        try:
            parser = parse_industry_tags if kind == 'industry' else parse_concept_tags
            return parser(body, symbol, raw_id, datetime.now(timezone.utc))
        except (StockTagError, ValueError) as error:
            error.raw_id = raw_id
            raise
