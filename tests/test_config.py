import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from stock_ingest.config import Config


def test_distributed_config_requires_external_connection(monkeypatch):
    path = Path(__file__).resolve().parents[1] / "config.json"
    assert "database_dsn" not in json.loads(path.read_text(encoding="utf-8"))
    monkeypatch.delenv("STOCK_DATABASE_DSN", raising=False)
    with pytest.raises(ValueError, match="STOCK_DATABASE_DSN"):
        Config.load(path)
    monkeypatch.setenv("STOCK_DATABASE_DSN", "dbname=example_test")
    config = Config.load(path)
    assert config.database_dsn == "dbname=example_test"
    assert "example_test" not in repr(config)


def test_environment_overrides_private_config(tmp_path, monkeypatch):
    path = tmp_path / "config.local.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "dbname=test_a"}))
    monkeypatch.delenv("STOCK_DATABASE_DSN", raising=False)
    assert Config.load(path).database_dsn == "dbname=test_a"
    monkeypatch.setenv("STOCK_DATABASE_DSN", "dbname=test_b")
    assert Config.load(path).database_dsn == "dbname=test_b"
    monkeypatch.setenv("STOCK_DATABASE_DSN", " ")
    with pytest.raises(ValueError, match="STOCK_DATABASE_DSN"):
        Config.load(path)


def test_frequency_floor_and_publication_cutoff(tmp_path):
    path = tmp_path / "config.json"
    data = {"start_date": "2026-06-01", "database_dsn": "postgresql://localhost/test",
            "post_request_delay_seconds": 1, "source_publication_hour_shanghai": 20}
    path.write_text(json.dumps(data))
    config = Config.load(path)
    assert config.publication_cutoff(datetime(2026, 9, 30, 8, tzinfo=timezone.utc)) == date(2026, 9, 29)
    assert config.publication_cutoff(datetime(2026, 9, 30, 12, tzinfo=timezone.utc)) == date(2026, 9, 30)
    data["post_request_delay_seconds"] = 0.5
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        Config.load(path)


@pytest.mark.parametrize("amount", [0, 1000000, "1000000.01"])
def test_amount_tolerance_uses_exact_cny_values(tmp_path, amount):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "unused",
                                "amount_tolerance_cny": amount}))
    assert Config.load(path).amount_tolerance_cny == Decimal(str(amount))


@pytest.mark.parametrize("amount", [-1, "NaN", "Infinity", "-Infinity", None, True, [], {}])
def test_invalid_amount_tolerance_cannot_start_collection(tmp_path, amount):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "unused",
                                "amount_tolerance_cny": amount}))
    with pytest.raises(ValueError, match="amount_tolerance_cny"):
        Config.load(path)


def test_all_five_applicable_raw_sources_can_be_configured(tmp_path):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"start_date": "2026-06-01", "database_dsn": "unused",
        "daily_fallback_sources": {"sh": ["sohu", "sina", "eastmoney"],
                                   "sz": ["baostock", "sohu", "eastmoney"], "bj": ["eastmoney"]}}))
    config = Config.load(path)
    assert len(config.daily_sources["sh"] + config.daily_fallback_sources["sh"]) == 5
    assert len(config.daily_sources["sz"] + config.daily_fallback_sources["sz"]) == 5
