"""Provider cooldowns survive restart and are shared by raw and QFQ fetches."""
import hashlib
import json
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.cli import fetch_source
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.source_health import SourceHealth
from stock_ingest.transport import SourceError


DAY = date(2026, 6, 1)
NOW = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)
RAW = "a" * 32


@pytest.fixture
def transport(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    body = b'{"message":"provider rejected the request"}'
    (raw_dir / f"{RAW}.bin").write_bytes(body)
    (raw_dir / f"{RAW}.json").write_text(json.dumps({"sha256": hashlib.sha256(body).hexdigest()}), encoding="utf-8")
    return SimpleNamespace(raw_dir=raw_dir, raw_ids=[],
                           source_health=SourceHealth(tmp_path, DAY, clock=lambda: NOW))


class Provider:
    def __init__(self, transport, errors=(), *, source="eastmoney", basis="unadjusted"):
        self.transport, self.errors, self.source, self.basis = transport, list(errors), source, basis
        self.calls = 0

    def fetch(self, symbol, *_):
        self.calls += 1
        if self.errors:
            error = self.errors.pop(0)
            self.transport.raw_ids.append(RAW)
            raise error
        return Batch(self.source, symbol, [], [RAW], {"adjustment": self.basis})


def fetch(transport, provider, symbol="sh.600001", attempts=2):
    return fetch_source(transport, provider, symbol, DAY, DAY, attempts)


@pytest.mark.parametrize("status", [401, 403, 429])
def test_access_pause_is_shared_by_raw_qfq_and_other_stocks_but_not_other_sources(transport, status):
    raw = Provider(transport, [SourceError("refused", RAW, status)])
    _, first, error = fetch(transport, raw)
    assert error.http_status == status and raw.calls == 1
    qfq = Provider(transport, basis="qfq")
    count = len(transport.raw_ids)
    batch, failures, paused = fetch(transport, qfq, "sh.600002")
    assert batch is None and paused.source_paused and qfq.calls == 0
    assert failures[0]["source_paused"] and failures[0]["raw_ids"] == [RAW]
    assert paused.raw_id == error.raw_id and len(transport.raw_ids) == count
    other = Provider(transport, source="tencent", basis="qfq")
    assert fetch(transport, other)[2] is None and other.calls == 1
    state = json.loads(transport.source_health.path.read_text(encoding="utf-8"))
    assert state["sources"]["eastmoney"]["raw_ids"] == [RAW]


def test_scope_pause_survives_process_reload_and_expires_at_next_scope(transport):
    provider = Provider(transport, [SourceError("forbidden", RAW, 403)])
    fetch(transport, provider)
    root = transport.raw_dir.parent
    transport.source_health = SourceHealth(root, DAY, clock=lambda: NOW + timedelta(hours=1))
    resumed = Provider(transport)
    assert fetch(transport, resumed)[2].source_paused and resumed.calls == 0
    transport.source_health = SourceHealth(root, DAY + timedelta(days=1), clock=lambda: NOW + timedelta(hours=2))
    assert fetch(transport, resumed)[2] is None and resumed.calls == 1


@pytest.mark.parametrize("status", [403, 429, 503])
def test_retry_after_deadline_survives_restart_and_scope_change(transport, status):
    provider = Provider(transport, [SourceError("wait", RAW, status, "90")])
    fetch(transport, provider)
    root = transport.raw_dir.parent
    transport.source_health = SourceHealth(root, DAY + timedelta(days=1), clock=lambda: NOW + timedelta(seconds=30))
    resumed = Provider(transport, basis="qfq")
    _, _, paused = fetch(transport, resumed)
    assert paused.source_paused and resumed.calls == 0 and float(paused.retry_after) == 60
    transport.source_health = SourceHealth(root, DAY + timedelta(days=1), clock=lambda: NOW + timedelta(seconds=91))
    assert fetch(transport, resumed)[2] is None and resumed.calls == 1


def test_timeout_retries_without_persistently_disabling_source(transport):
    provider = Provider(transport, [SourceError("timeout", RAW)])
    batch, failures, error = fetch(transport, provider)
    assert error is None and batch is not None and provider.calls == 2 and len(failures) == 1
    assert transport.source_health.paused("eastmoney") is None
    assert not transport.source_health.path.exists()


@pytest.mark.parametrize("damage", ["hash", "missing"])
def test_paused_source_requires_original_evidence_and_never_refetches_on_damage(transport, damage):
    fetch(transport, Provider(transport, [SourceError("refused", RAW, 403)]))
    path = transport.raw_dir / f"{RAW}.bin"
    if damage == "hash":
        path.write_bytes(b"corrupted evidence")
    else:
        path.unlink()
    provider = Provider(transport)
    with pytest.raises(ValueError if damage == "hash" else FileNotFoundError):
        fetch(transport, provider)
    assert provider.calls == 0


def test_fresh_source_with_bad_archive_is_not_treated_as_fallback_failure(transport):
    (transport.raw_dir / f"{RAW}.bin").write_bytes(b"bad evidence")
    provider = Provider(transport)
    with pytest.raises(ValueError, match="hash mismatch"):
        fetch(transport, provider)
    assert provider.calls == 1


def test_provider_local_io_is_not_swallowed_as_source_failure(transport):
    with pytest.raises(PermissionError):
        fetch(transport, Provider(transport, [PermissionError("local archive denied")]))


def test_pause_without_raw_evidence_is_rejected(transport):
    provider = Provider(transport, [SourceError("forbidden", http_status=403)])
    # No response archive is reported by this broken adapter.
    provider.transport = SimpleNamespace(raw_ids=[])
    with pytest.raises(ValueError, match="without archived evidence"):
        fetch(transport, provider)


def test_corrupt_pause_state_does_not_erase_retry_after_on_repeated_startup(transport):
    path = transport.source_health.path
    path.write_bytes(b"invalid state")
    for _ in range(2):
        with pytest.raises(ValueError, match="recover source pause"):
            SourceHealth(path.parent, DAY)


def test_persist_failure_prevents_continuing_with_unrecorded_pause(transport, monkeypatch):
    monkeypatch.setattr(transport.source_health.writer, "save", lambda _: False)
    with pytest.raises(OSError, match="persist source pause"):
        fetch(transport, Provider(transport, [SourceError("forbidden", RAW, 403)]))


def test_real_fetch_collection_replaces_denied_source_and_reuses_pause_for_next_stock(transport, monkeypatch):
    symbols = ["sh.600001", "sh.600002"]
    calls, saves, reports, events = [], [], [], []
    config = SimpleNamespace(start_date=DAY, publication_cutoff=lambda: DAY,
        data_dir=transport.raw_dir.parent, post_request_delay_seconds=1, http_proxy_mode="direct",
        source_attempts=2, daily_sources={"sh": ["tencent", "sina"]},
        daily_fallback_sources={"sh": ["eastmoney"]}, optional_markets=[],
        consecutive_failure_limit=3, qfq_enabled=False)
    database = SimpleNamespace(
        get_securities=lambda _: [Security(symbol, symbol) for symbol in symbols],
        get_industry_status=lambda scope: dict.fromkeys(scope, "mapped"),
        next_start_dates=lambda scope, _: dict.fromkeys(scope, DAY),
        pending_symbols=lambda _s, _e, scope: scope,
        start_run=lambda *_: "source-health-collection",
        save_multi_result=lambda _run, symbol, _batches, result, *_: saves.append((symbol, result)),
        save_result=lambda *_: pytest.fail("Replaced primary source requires multi-source proof"),
        finish_run=lambda _run, status, summary: reports.append((status, deepcopy(summary))),
        get_summary=lambda _: {})

    class DailyProvider:
        def __init__(self, source):
            self.source, self.last_raw_ids = source, []

        def close(self):
            pass

        def fetch(self, symbol, *_):
            calls.append((symbol, self.source))
            if self.source == "tencent":
                transport.raw_ids.append(RAW)
                raise SourceError("HTTP 403", RAW, 403)
            bar = Bar(DAY, Decimal(10), Decimal(12), Decimal(9), Decimal(11), Decimal(100), Decimal(1100))
            return Batch(self.source, symbol, [bar], [RAW], {"adjustment": "unadjusted"})

    for name, source in (("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                         ("SinaProvider", "sina"), ("EastMoneyProvider", "eastmoney"),
                         ("SohuProvider", "sohu")):
        monkeypatch.setattr(cli, name, lambda *_, source=source: DailyProvider(source))
    monkeypatch.setattr(cli, "trading_calendar", lambda *_: [DAY])
    monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append(dict(event=event, **fields)))
    assert cli.collect(config, database, transport,
                       SimpleNamespace(symbols=None, start=None, end=DAY, refresh=False)) == 0
    assert calls == [(symbols[0], "tencent"), (symbols[0], "sina"), (symbols[0], "eastmoney"),
                     (symbols[1], "sina"), (symbols[1], "eastmoney")]
    assert len(saves) == 2 and all(result.verified for _, result in saves)
    assert all(set(result.field_checks[str(DAY)]["witness_sources"]) == {"sina", "eastmoney"}
               for _, result in saves)
    assert reports[-1][0] == "completed" and reports[-1][1]["errors"] == 0
    checked = [event for event in events if event["event"] == "security_checked"]
    assert checked[1]["failure_details"][0]["attempts"][0]["source_paused"]
