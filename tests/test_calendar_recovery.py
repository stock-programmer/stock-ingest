import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.providers import BaoStockProvider, ProviderError
from stock_ingest.runtime import StatusWriter
from stock_ingest.transport import Transport


START, END = date(2026, 6, 1), date(2026, 6, 2)


@pytest.fixture
def calendar_env(tmp_path):
    transport = Transport(tmp_path)
    config = SimpleNamespace(data_dir=tmp_path, source_attempts=2)

    class Calendar:
        calls = 0
        last_raw_ids = []

        def trading_dates(self, start, end):
            self.calls += 1
            self.last_raw_ids = [transport.archive("baostock", "calendar", {}, b"new checked calendar")]
            return [START, END]

    provider = Calendar()
    yield config, transport, provider
    transport.close()


def collect(env):
    return cli.trading_calendar(*env, START, END)


def test_corrupt_json_is_preserved_and_calendar_is_refetched(calendar_env):
    config, _, provider = calendar_env
    cache = config.data_dir / "calendar.json"
    cache.write_bytes(b"\x00" * 100)
    assert collect(calendar_env) == [START, END]
    assert provider.calls == 1
    assert next(config.data_dir.glob("calendar.json.corrupt-*")).read_bytes() == b"\x00" * 100
    assert json.loads(cache.read_text())['trading_dates'] == [str(START), str(END)]


@pytest.mark.parametrize("damage", ["missing_body", "missing_metadata", "hash_mismatch", "corrupt_metadata"])
def test_bad_cached_evidence_is_preserved_and_refetched(calendar_env, damage):
    config, transport, provider = calendar_env
    collect(calendar_env)
    old_raw = provider.last_raw_ids[0]
    body = transport.raw_dir / f"{old_raw}.bin"
    metadata = transport.raw_dir / f"{old_raw}.json"
    if damage == "missing_body":
        body.unlink()
    elif damage == "missing_metadata":
        metadata.unlink()
    elif damage == "hash_mismatch":
        body.write_bytes(b"damaged")
    else:
        metadata.write_bytes(b"\x00" * 50)
    assert collect(calendar_env) == [START, END]
    assert provider.calls == 2
    assert provider.last_raw_ids != [old_raw]
    assert list(config.data_dir.glob("calendar.json.corrupt-*"))
    if damage == "hash_mismatch":
        assert body.read_bytes() == b"damaged"


def test_valid_cache_does_not_request_source(calendar_env):
    collect(calendar_env)
    assert collect(calendar_env) == [START, END]
    assert calendar_env[2].calls == 1


def test_corrupt_primary_recovers_valid_backup_without_request(calendar_env):
    config, _, provider = calendar_env
    collect(calendar_env)
    cache = config.data_dir / "calendar.json"
    assert StatusWriter(cache).save(json.loads(cache.read_text()))
    cache.write_bytes(b"\x00")
    assert collect(calendar_env) == [START, END]
    assert provider.calls == 1


def test_new_incomplete_calendar_is_rejected_and_never_cached(calendar_env, monkeypatch):
    config, transport, _ = calendar_env
    provider = BaoStockProvider(transport)
    monkeypatch.setattr(provider, "_execute", lambda *_: [
        {"calendar_date": str(START), "is_trading_day": "1"}])
    with pytest.raises(ProviderError, match="incomplete"):
        cli.trading_calendar(config, transport, provider, START, END)
    assert not (config.data_dir / "calendar.json").exists()


@pytest.mark.parametrize("days", [[END, START], [START, START], [date(2026, 6, 3)]])
def test_new_malformed_calendar_is_never_cached(calendar_env, monkeypatch, days):
    config, _, provider = calendar_env
    monkeypatch.setattr(provider, "trading_dates", lambda *_: days)
    with pytest.raises(ValueError, match="Invalid fetched calendar"):
        collect(calendar_env)
    assert not (config.data_dir / "calendar.json").exists()


def test_cache_permission_error_is_not_treated_as_miss(calendar_env, monkeypatch):
    config, _, provider = calendar_env
    collect(calendar_env)
    raw_path = config.data_dir / "raw" / f"{provider.last_raw_ids[0]}.bin"
    original = Path.read_bytes

    def deny(path):
        if path == raw_path:
            raise PermissionError("access denied")
        return original(path)

    monkeypatch.setattr(Path, "read_bytes", deny)
    with pytest.raises(PermissionError, match="access denied"):
        collect(calendar_env)
    assert provider.calls == 1
    assert not list(config.data_dir.glob("calendar.json.corrupt-*"))


def test_failed_cache_write_is_reported_as_io_error(calendar_env, monkeypatch):
    monkeypatch.setattr(StatusWriter, "save", lambda *_: False)
    with pytest.raises(OSError, match="Cannot persist calendar cache"):
        collect(calendar_env)
