import json

import pytest

from stock_ingest.config import Config


def load_config(tmp_path, **extra):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "unused", **extra}))
    return Config.load(path)


def test_legacy_config_keeps_raw_scope_and_explicit_enable_adds_qfq(tmp_path):
    assert load_config(tmp_path).qfq_enabled is False
    config = load_config(tmp_path, qfq_enabled=True)
    assert config.qfq_enabled is True
    assert config.qfq_sources == {market: ["tencent", "sohu"] for market in ("sh", "sz", "bj")}
    assert config.qfq_fallback_sources == {"sh": ["baostock", "sina", "eastmoney"], "sz": ["baostock", "sina", "eastmoney"], "bj": ["sina", "eastmoney"]}


@pytest.mark.parametrize("enabled", ["true", "false", 0, 1, None])
def test_qfq_enable_requires_json_boolean(tmp_path, enabled):
    with pytest.raises(ValueError, match="qfq_enabled"):
        load_config(tmp_path, qfq_enabled=enabled)


@pytest.mark.parametrize("sources", [
    None, {}, {"sh": ["tencent", "eastmoney"]},
    {market: ["tencent", "tencent"] for market in ("sh", "sz", "bj")},
    {market: ["tencent", "baostock"] for market in ("sh", "sz", "bj")},
    {market: ["unknown", "eastmoney"] for market in ("sh", "sz", "bj")},
    {market: "tencent,eastmoney" for market in ("sh", "sz", "bj")},
])
def test_qfq_rejects_incomplete_routing_or_incompatible_price_convention(tmp_path, sources):
    with pytest.raises(ValueError, match="qfq"):
        load_config(tmp_path, qfq_enabled=True, qfq_sources=sources)


def test_legacy_explicit_pair_gets_all_other_supported_sources_as_backups(tmp_path):
    primary = {market: ["tencent", "eastmoney"] for market in ("sh", "sz", "bj")}
    config = load_config(tmp_path, qfq_sources=primary)
    assert config.qfq_fallback_sources == {"sh": ["sohu", "baostock", "sina"], "sz": ["sohu", "baostock", "sina"], "bj": ["sohu", "sina"]}


@pytest.mark.parametrize("extra", [None, {}, {"sh": []},
    {market: ["tencent"] for market in ("sh", "sz", "bj")},
    {market: ["baostock"] for market in ("sh", "sz", "bj")},
    {market: ["eastmoney", "eastmoney"] for market in ("sh", "sz", "bj")},
    {market: ["unknown"] for market in ("sh", "sz", "bj")}])
def test_invalid_or_duplicate_qfq_backups_fail_configuration(tmp_path, extra):
    with pytest.raises(ValueError, match="qfq"):
        load_config(tmp_path, qfq_fallback_sources=extra)
