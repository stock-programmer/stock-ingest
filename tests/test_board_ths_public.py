import json
from datetime import date
from decimal import Decimal

import pytest

from stock_ingest.board_provider import BoardProviderError
from stock_ingest.board_ths_public import ThsPublicBoards
from stock_ingest.transport import SourceError


BOARD = {"source": "ths", "board_type": "industry", "code": "881281.TI", "name": "电池"}


class Wire:
    def __init__(self, *bodies):
        self.bodies = list(bodies)
        self.requests = []

    def get(self, url, params=None, headers=None):
        self.requests.append((url, params, headers))
        value = self.bodies.pop(0)
        if isinstance(value, Exception):
            raise value
        return value, f"raw-{len(self.requests)}"


def html(body):
    return ('<html><head><meta charset="gbk"></head><body>' + body + '</body></html>').encode("gb18030")


def menu(kind, entries):
    return '<div class="cate_inner visible">' + ''.join(
        f'<a href="http://q.10jqka.com.cn/{kind}/detail/code/{code}/">{name}</a>' for code, name in entries) + '</div>'


def concepts(entries, mapping=None):
    mapping = {"0": {"platecode": "885333", "platename": "移动支付", "cid": "300188"}} if mapping is None else mapping
    return html(menu("gn", entries) + "<input id='gnSection' value='" + json.dumps(mapping) + "'>")


def detail(code, name):
    return html(f"<input id='clid' value='{code}'><div class='board-hq'><h3>{name}<span>{code}</span></h3></div>")


def candle(day, close="11"):
    return f"{day},10,12,9,{close},1000,10000,,,,0"


def jsonp(period, rows, code="881281", **fields):
    return (f"quotebridge_v4_line_bk_{code}_01_{period}(" +
            json.dumps({"data": ";".join(rows), **fields}) + ");").encode()


def recent(rows=None, counts=None, code="881281"):
    rows = [candle("20260924"), candle("20261009")] if rows is None else rows
    return jsonp("last", rows, code=code, num=len(rows), name="电池", year=counts or {"2026": 2})


def test_industry_menu_uses_published_index_codes_and_chinese_names():
    adapter = ThsPublicBoards(Wire(html(menu("thshy", [("881281", "电池"), ("881121", "半导体")]))))
    rows = adapter.catalog("industry")
    assert [r["code"] for r in rows] == ["881281.TI", "881121.TI"]
    assert rows[0]["name"] == "电池"
    assert rows[0]["raw_ids"] == ["raw-1"]
    assert adapter.catalog_coverage["industry"]["excludes_unlisted_subindustries"] is True
    assert adapter.catalog_coverage["industry"]["coverage_scope"] == "public_industry_menu"
    assert adapter.catalog_coverage["industry"]["scope_complete"] is True
    assert adapter.catalog_coverage["industry"]["complete"] is False
    assert adapter.catalog_coverage["industry"]["reason"] == "public_menu_excludes_subindustry_catalog"


def test_concepts_use_explicit_platecode_not_web_category_id_and_report_subset():
    mapping = {"0": {"platecode": "885333", "platename": "移动支付", "cid": "300188"}}
    body = html(menu("gn", [("300188", "移动支付"), ("300999", "未映射")]) +
                "<input id='gnSection' value='" + json.dumps(mapping) + "'>")
    adapter = ThsPublicBoards(Wire(body, SourceError("HTTP 502", "failed-raw", 502)))
    rows = adapter.catalog("concept")
    assert rows[0]["code"] == "885333.TI"
    assert adapter.catalog_coverage["concept"]["complete"] is False
    assert adapter.catalog_coverage["concept"]["unmapped_menu_count"] == 1
    assert adapter.catalog_coverage["concept"]["errors"][0]["raw_id"] == "failed-raw"


def test_concept_details_complete_missing_mappings_and_preserve_individual_raw_evidence():
    main = concepts([("300188", "移动支付"), ("301558", "阿里巴巴概念")])
    wire = Wire(main, detail("885611", "阿里巴巴概念"), main)
    adapter = ThsPublicBoards(wire)
    rows = adapter.catalog("concept")
    assert [row["code"] for row in rows] == ["885333.TI", "885611.TI"]
    assert rows[1]["raw_ids"] == ["raw-1", "raw-2"]
    assert wire.requests[1][0].endswith("gn/detail/code/301558/")
    assert adapter.catalog_coverage["concept"]["complete"] is True
    assert adapter.catalog_coverage["concept"]["unmapped_menu_count"] == 0
    assert len(adapter.catalog("concept")) == 2
    assert len(wire.requests) == 3  # A repeated catalog never re-fetches details.


@pytest.mark.parametrize("status", [401, 403, 429])
def test_concept_access_rejection_stops_further_details_but_preserves_verified_entries(status):
    main = concepts([("300188", "移动支付"), ("301558", "阿里巴巴概念"),
                     ("301259", "百度概念"), ("308972", "比亚迪概念")])
    wire = Wire(main, detail("885611", "阿里巴巴概念"), SourceError("access rejected", "denied-raw", status), main)
    adapter = ThsPublicBoards(wire)
    rows = adapter.catalog("concept")
    assert [row["code"] for row in rows] == ["885333.TI", "885611.TI"]
    assert len(wire.requests) == 3
    coverage = adapter.catalog_coverage["concept"]
    assert coverage["unmapped_menu_codes"] == ["301259", "308972"]
    assert coverage["stopped_http_status"] == status
    assert coverage["errors"][0]["raw_id"] == "denied-raw"
    # The next catalog retains successful detail evidence and the denial,
    # without issuing new requests against the restricted route.
    assert [row["code"] for row in adapter.catalog("concept")] == ["885333.TI", "885611.TI"]
    assert len(wire.requests) == 4
    assert adapter.catalog_coverage["concept"]["errors"][0]["raw_id"] == "denied-raw"


def test_detail_failure_is_cached_but_does_not_block_other_public_pages():
    main = concepts([("300188", "移动支付"), ("301558", "阿里巴巴概念"), ("301259", "百度概念")])
    wire = Wire(main, SourceError("temporary upstream error", "failed-raw", 502), detail("885362", "百度概念"), main)
    adapter = ThsPublicBoards(wire)
    assert [row["code"] for row in adapter.catalog("concept")] == ["885333.TI", "885362.TI"]
    assert adapter.catalog_coverage["concept"]["complete"] is False
    assert adapter.catalog_coverage["concept"]["stopped_http_status"] is None
    assert len(adapter.catalog("concept")) == 2
    assert len(wire.requests) == 4


def test_mismatched_detail_name_is_not_published_and_stop_signal_is_not_swallowed():
    main = concepts([("300188", "移动支付"), ("301558", "阿里巴巴概念")])
    adapter = ThsPublicBoards(Wire(main, detail("885611", "错误板块")))
    assert len(adapter.catalog("concept")) == 1
    assert "mismatch" in adapter.catalog_coverage["concept"]["errors"][0]["reason"]
    class StopRequested(Exception):
        pass
    with pytest.raises(StopRequested):
        ThsPublicBoards(Wire(main, StopRequested())).catalog("concept")


def test_extra_industry_must_match_official_detail_identity_and_name():
    body = html("<input id='clid' value='884312'><div class='board-hq'><h3>其他电池<span>884312</span></h3></div>")
    adapter = ThsPublicBoards(Wire(body))
    rows = adapter.extra_catalog(["884312"])
    assert rows == [{"source": "ths", "board_type": "industry", "code": "884312.TI", "name": "其他电池", "raw_ids": ["raw-1"]}]
    assert adapter.catalog_coverage["extra_industry"]["scope_complete"] is True
    assert adapter.catalog_coverage["extra_industry"]["complete"] is False
    with pytest.raises(BoardProviderError, match="identity"):
        ThsPublicBoards(Wire(body)).extra_catalog(["884311"])


def test_annual_candles_require_correct_identity_counts_and_preserve_missing_days():
    wire = Wire(recent(), jsonp(2026, [candle("20261009"), candle("20260924", "10")]))
    adapter = ThsPublicBoards(wire)
    rows = adapter.bars(BOARD, date(2026, 9, 24), date(2026, 10, 9))
    assert [r["trade_date"] for r in rows] == [date(2026, 9, 24), date(2026, 10, 9)]
    assert rows[0]["close"] == Decimal(10)
    assert rows[0]["raw_ids"] == ["raw-2"]
    assert rows[0]["amount"] is None
    assert len(adapter.close_observations(BOARD, date(2025, 1, 1), date(2026, 10, 9))) == 2
    assert len(adapter.bars(BOARD, date(2026, 10, 9), date(2026, 10, 9))) == 1
    assert len(wire.requests) == 2


def test_year_boundary_fetches_both_annual_files_and_retains_their_evidence():
    wire = Wire(recent(counts={"2025": 1, "2026": 1}),
                jsonp(2025, [candle("20251231")]), jsonp(2026, [candle("20260105")]))
    rows = ThsPublicBoards(wire).bars(BOARD, date(2025, 12, 31), date(2026, 1, 5))
    assert [r["raw_ids"] for r in rows] == [["raw-2"], ["raw-3"]]


@pytest.mark.parametrize("body", [
    jsonp(2026, [candle("20260924")]),
    jsonp(2026, [candle("20260924"), candle("20260924")]),
    jsonp(2026, [candle("20250924"), candle("20261009")]),
    jsonp(2026, [candle("20260924"), candle("20261009")], code="884312"),
    jsonp(2026, [candle("20260924"), candle("20261009", "NaN")]),
    jsonp(2026, []), b"<html>challenge</html>",
])
def test_incomplete_wrong_identity_malformed_or_bad_price_years_fail(body):
    with pytest.raises(BoardProviderError):
        ThsPublicBoards(Wire(recent(), body)).bars(BOARD, date(2026, 1, 1), date(2026, 10, 9))


def test_menu_duplicates_and_mapping_mismatch_fail():
    body = html(menu("thshy", [("881281", "电池"), ("881281", "不同名称")]))
    with pytest.raises(BoardProviderError, match="Duplicate"):
        ThsPublicBoards(Wire(body)).catalog("industry")
    mapping = {"0": {"platecode": "885333", "platename": "错误名称", "cid": "300188"}}
    body = html(menu("gn", [("300188", "移动支付")]) + "<input id='gnSection' value='" + json.dumps(mapping) + "'>")
    with pytest.raises(BoardProviderError, match="mismatch"):
        ThsPublicBoards(Wire(body)).catalog("concept")


def test_public_members_are_explicitly_unavailable_and_foreign_indices_rejected():
    wire = Wire()
    adapter = ThsPublicBoards(wire)
    assert adapter.supports_members is False
    with pytest.raises(BoardProviderError, match="partial snapshot"):
        adapter.members(BOARD)
    for board in [{**BOARD, "source": "shenwan"}, {**BOARD, "code": "300188.TI"}]:
        with pytest.raises(BoardProviderError):
            adapter.bars(board, date(2026, 9, 24), date(2026, 10, 9))
    assert wire.requests == []
