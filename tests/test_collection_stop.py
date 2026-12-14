"""Stop requests retain the last committed stock and never begin the next one."""
from copy import deepcopy
from datetime import date
import json
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.models import Batch, CheckResult, Security


def test_existing_stop_prevents_database_and_network_start(monkeypatch, tmp_path, capsys):
    marker = tmp_path / "collector.stop"
    marker.write_text("requested", encoding="utf-8")
    monkeypatch.setattr(cli.Config, "load", lambda _: SimpleNamespace(data_dir=tmp_path))

    def unexpected(*args, **kwargs):
        pytest.fail("A stopped collector must not open a database or network transport")

    monkeypatch.setattr(cli, "Database", unexpected)
    monkeypatch.setattr(cli, "Transport", unexpected)
    assert cli.main(["collect", "--sync-metadata"]) == 130
    event = json.loads(capsys.readouterr().out)
    assert event["event"] == "interrupted"
    assert event["restartable"] is False
    assert marker.exists(), "Only explicit start may remove the durable stop request"


@pytest.mark.parametrize("symbol_count", [1, 2])
@pytest.mark.parametrize("qfq_enabled", [False, True])
def test_stop_finishes_current_security_before_next(monkeypatch, tmp_path, symbol_count, qfq_enabled):
    day = date(2026, 6, 1)
    symbols = ["sz.000001", "sz.000002"][:symbol_count]
    calls, saved, adjusted, finished, closed = [], [], [], [], []
    config = SimpleNamespace(
        data_dir=tmp_path, start_date=day, publication_cutoff=lambda: day,
        post_request_delay_seconds=1, http_proxy_mode="direct", source_attempts=2,
        daily_sources={"sz": ["tencent", "sina"]}, consecutive_failure_limit=3,
        qfq_enabled=qfq_enabled, qfq_sources={"sz": ["tencent", "sina"]})

    def save(_run, symbol, *_):
        saved.append(symbol)
        (tmp_path / "collector.stop").write_text("requested during first commit", encoding="utf-8")

    db = SimpleNamespace(
        get_securities=lambda _: [Security(symbol, symbol) for symbol in symbols],
        get_industry_status=lambda scope: dict.fromkeys(scope, "mapped"),
        next_start_dates=lambda scope, _: dict.fromkeys(scope, day),
        pending_symbols=lambda _start, _end, scope: scope,
        start_run=lambda *_: "stop-test", save_result=save,
        finish_run=lambda _run, status, summary: finished.append((status, deepcopy(summary))))
    for name, source in [("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                         ("SinaProvider", "sina"), ("SohuProvider", "sohu"),
                         ("EastMoneyProvider", "eastmoney")]:
        monkeypatch.setattr(cli, name, lambda *_, source=source: SimpleNamespace(
            source=source, last_raw_ids=[], close=lambda: closed.append(source)))
    monkeypatch.setattr(cli, "trading_calendar", lambda *_: [day])
    monkeypatch.setattr(cli, "verify", lambda *_, **__: CheckResult(expected_dates=[day]))

    def fetch(_transport, provider, symbol, *_):
        calls.append((symbol, provider.source))
        return Batch(provider.source, symbol, [], []), [], None

    def adjusted_collect(_config, _db, _transport, security, *_, **__):
        adjusted.append(security.symbol)
        return dict(status="VERIFIED", verified_rows=1, expected_sessions=1, checked_sessions=1,
                    errors=0, warnings=0, source_failures=0, retry_attempts=0,
                    transient_source_failures=0, permanent_source_failures=0,
                    retryable=False, stop_policy=None)

    monkeypatch.setattr(cli, "fetch_source", fetch)
    monkeypatch.setattr(cli, "collect_qfq_security", adjusted_collect)
    with pytest.raises(KeyboardInterrupt, match="collector.stop"):
        cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
            symbols=None, start=None, end=day, refresh=False))
    assert calls == [(symbols[0], "tencent"), (symbols[0], "sina")]
    assert saved == [symbols[0]]
    assert adjusted == ([symbols[0]] if qfq_enabled else [])
    assert closed == ["baostock"]
    status, summary = finished[-1]
    assert status == "interrupted"
    assert summary["processed"] == summary["position"] == 1
    assert summary["unprocessed"] == symbol_count - 1
    assert summary["restartable"] is False
    assert summary["stop_reason"] == "user_interrupted"
