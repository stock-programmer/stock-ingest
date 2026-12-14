import json

import pytest

from stock_ingest.config import Config


def load(tmp_path, routing):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "postgresql://local/test",
                                "daily_fallback_sources": routing}), encoding="utf-8")
    return Config.load(path)


def test_fallback_order_and_market_capabilities(tmp_path):
    routing = {"sh": ["sohu", "eastmoney"], "sz": ["baostock", "eastmoney"], "bj": ["eastmoney"]}
    assert load(tmp_path, routing).daily_fallback_sources == routing


@pytest.mark.parametrize("routing", [
    {"sh": ["tencent"], "sz": [], "bj": []},
    {"sh": ["sohu", "sohu"], "sz": [], "bj": []},
    {"sh": [], "sz": [], "bj": ["baostock"]},
    {"sh": [], "sz": [], "bj": ["sohu"]},
    {"sh": [], "sz": [], "bj": ["made_up"]},
    {"sh": [], "sz": []},
    {"sh": [], "sz": [], "bj": "eastmoney"},
    {"sh": [], "sz": [], "bj": [None]},
    None,
])
def test_reject_unsupported_or_duplicate_sources(tmp_path, routing):
    with pytest.raises(ValueError):
        load(tmp_path, routing)
