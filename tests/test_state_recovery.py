import json
from pathlib import Path

import pytest

from stock_ingest.runtime import StatusWriter, load_state


def test_null_filled_state_restores_previous_durable_generation(tmp_path):
    path = tmp_path / "state.json"
    writer = StatusWriter(path)
    assert writer.save({"status": "watching", "counter": 1})
    assert writer.save({"status": "watching", "counter": 2})
    path.write_bytes(b"\0" * 623)
    recovered = load_state(path)
    assert recovered["counter"] == 1
    assert json.loads(path.read_text())["counter"] == 1
    evidence = list(tmp_path.glob("state.json.corrupt-*"))
    assert len(evidence) == 1 and evidence[0].read_bytes() == b"\0" * 623


def test_both_generations_invalid_are_preserved_and_reported_missing(tmp_path):
    path = tmp_path / "state.json"
    path.write_bytes(b"\0\0")
    path.with_suffix(".json.bak").write_text("[]")
    assert load_state(path) is None
    assert len(list(tmp_path.glob("*.corrupt-*"))) == 2


def test_access_denial_never_becomes_permission_to_launch(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text('{"status":"running"}')
    real = Path.read_text
    def denied(self, *args, **kwargs):
        if self == path:
            raise PermissionError("test locked file")
        return real(self, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", denied)
    with pytest.raises(PermissionError):
        load_state(path)
    assert not list(tmp_path.glob("*.corrupt-*"))


def test_new_status_and_previous_generation_are_synced_before_replacement(tmp_path, monkeypatch):
    import stock_ingest.runtime as runtime
    path = tmp_path / "state.json"
    syncs = []
    original = runtime.os.fsync
    def sync(fd):
        syncs.append(fd)
        original(fd)
    monkeypatch.setattr(runtime.os, "fsync", sync)
    writer = StatusWriter(path)
    assert writer.save({"counter": 1})
    assert writer.save({"counter": 2})
    assert len(syncs) == 3
    assert json.loads(path.read_text())["counter"] == 2
    assert json.loads(path.with_suffix(".json.bak").read_text())["counter"] == 1


def test_source_archive_is_synced_before_it_can_be_referenced(tmp_path, monkeypatch):
    import stock_ingest.transport as transport_module
    transport = transport_module.Transport(tmp_path)
    syncs = []
    original = transport_module.os.fsync
    def sync(fd):
        assert transport.raw_ids == []
        syncs.append(fd)
        original(fd)
    monkeypatch.setattr(transport_module.os, "fsync", sync)
    raw_id = transport.archive("test", "daily", {}, b"original response")
    assert len(syncs) == 2
    assert transport.raw_ids == [raw_id]
