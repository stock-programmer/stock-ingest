from dataclasses import replace
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.config import Config
from stock_ingest.runtime import load_state
from stock_ingest.transport import Transport


def setup_sources(tmp_path, monkeypatch, symbol="sh.600001"):
    transport = Transport(tmp_path)
    calls = []
    stocks = [SimpleNamespace(symbol=symbol)]
    industries = [SimpleNamespace(symbol=symbol, status="mapped")]
    def securities(t):
        calls.append("master")
        t.archive("test", "master", {}, b"official universe")
        return stocks
    def industry(t, symbols, as_of):
        calls.append("industry")
        t.archive("test", "industry", {}, b"official classifications")
        return industries
    monkeypatch.setattr(cli, "fetch_securities", securities)
    monkeypatch.setattr(cli, "fetch_industries", industry)
    monkeypatch.setattr(cli, "industry_summary", lambda rows: {"mapped": len(rows)})
    db = SimpleNamespace(sync_security_snapshot=lambda rows: calls.append("save_master"),
                         upsert_industries=lambda rows: calls.append("save_industry"))
    config = Config(tmp_path, date(2026, 6, 1), "postgresql://invalid-do-not-connect/test", tmp_path)
    return config, db, transport, calls, industries


def test_daily_metadata_success_is_reused_only_with_intact_source_evidence(tmp_path, monkeypatch):
    config, db, transport, calls, _ = setup_sources(tmp_path, monkeypatch)
    cli.sync_metadata_if_due(config, db, transport)
    cli.sync_metadata_if_due(config, db, transport)
    assert calls == ["master", "save_master", "industry", "save_industry"]
    cache = load_state(tmp_path / "metadata-sync.json")
    (transport.raw_dir / f"{cache['raw_ids'][0]}.bin").write_bytes(b"\0")
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2
    assert len(transport.raw_ids) == 4


def test_partial_industry_universe_is_never_cached_as_success(tmp_path, monkeypatch):
    config, db, transport, calls, industries = setup_sources(tmp_path, monkeypatch)
    industries.clear()
    with pytest.raises(ValueError, match="did not cover"):
        cli.sync_metadata_if_due(config, db, transport)
    assert "save_industry" not in calls
    assert not (tmp_path / "metadata-sync.json").exists()


def test_unmapped_industry_does_not_suppress_later_recovery(tmp_path, monkeypatch):
    config, db, transport, calls, industries = setup_sources(tmp_path, monkeypatch)
    industries[0].status = "unmapped"
    cli.sync_metadata_if_due(config, db, transport)
    assert not (tmp_path / "metadata-sync.json").exists()
    industries[0].status = "mapped"
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2
    assert load_state(tmp_path / "metadata-sync.json")["completed"] is True


def test_optional_industry_cache_is_invalidated_when_market_becomes_required(tmp_path, monkeypatch):
    config, db, transport, calls, industries = setup_sources(tmp_path, monkeypatch, "bj.920008")
    config = replace(config, optional_markets=["bj"])
    industries[0].status = "unmapped"
    cli.sync_metadata_if_due(config, db, transport)
    cache = load_state(tmp_path / "metadata-sync.json")
    assert cache["completed"] and cache["optional_industry_pending"] == {"bj.920008": "unmapped"}
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 1
    config = replace(config, optional_markets=[])
    cli.sync_metadata_if_due(config, db, transport)
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 3


def test_optional_market_does_not_waive_required_industry_failure(tmp_path, monkeypatch):
    config, db, transport, calls, industries = setup_sources(tmp_path, monkeypatch)
    config = replace(config, optional_markets=["bj"])
    industries[0].status = "unmapped"
    cli.sync_metadata_if_due(config, db, transport)
    assert not (tmp_path / "metadata-sync.json").exists()


def freeze_time(monkeypatch, local_time):
    instant = datetime.fromisoformat(local_time)

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz)

    monkeypatch.setattr(cli, "datetime", FrozenDatetime)


@pytest.mark.parametrize("publication_hour", [18, 20])
def test_evening_refresh_discovers_listing_missing_from_morning_snapshot(tmp_path, monkeypatch, publication_hour):
    config, db, transport, calls, industries = setup_sources(tmp_path, monkeypatch)
    config = replace(config, source_publication_hour_shanghai=publication_hour)
    snapshots = []
    db.sync_security_snapshot = lambda rows: snapshots.append([row.symbol for row in rows])
    freeze_time(monkeypatch, "2026-10-09T03:00:00+08:00")
    cli.sync_metadata_if_due(config, db, transport)

    def updated_securities(t):
        calls.append("master")
        t.archive("test", "master", {}, b"official universe with IPO")
        return [SimpleNamespace(symbol="sh.600001"), SimpleNamespace(symbol="sz.001999")]

    monkeypatch.setattr(cli, "fetch_securities", updated_securities)
    industries.append(SimpleNamespace(symbol="sz.001999", status="mapped"))
    freeze_time(monkeypatch, f"2026-10-09T{publication_hour - 1}:59:59+08:00")
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 1

    freeze_time(monkeypatch, f"2026-10-09T{publication_hour}:00:00+08:00")
    cli.sync_metadata_if_due(config, db, transport)
    assert snapshots == [["sh.600001"], ["sh.600001", "sz.001999"]]
    cache = load_state(tmp_path / "metadata-sync.json")
    assert cache["publication_cutoff"] == "2026-10-09"
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2


def test_next_calendar_day_refreshes_even_if_publication_cutoff_is_unchanged(tmp_path, monkeypatch):
    config, db, transport, calls, _ = setup_sources(tmp_path, monkeypatch)
    freeze_time(monkeypatch, "2026-10-09T21:00:00+08:00")
    cli.sync_metadata_if_due(config, db, transport)
    freeze_time(monkeypatch, "2026-10-10T03:00:00+08:00")
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2


def test_cache_without_publication_cutoff_is_refreshed_once(tmp_path, monkeypatch):
    from stock_ingest.runtime import StatusWriter

    config, db, transport, calls, _ = setup_sources(tmp_path, monkeypatch)
    cli.sync_metadata_if_due(config, db, transport)
    path = tmp_path / "metadata-sync.json"
    cache = load_state(path)
    cache.pop("publication_cutoff", None)
    StatusWriter(path).save(cache)
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2
    cli.sync_metadata_if_due(config, db, transport)
    assert calls.count("master") == 2
