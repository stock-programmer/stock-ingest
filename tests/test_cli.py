import json
from datetime import date, datetime, timezone
from types import SimpleNamespace

import psycopg
import pytest
from filelock import Timeout

from stock_ingest import cli
from stock_ingest.cli import failure_policy, fetch_source, retry_after_seconds
from stock_ingest.models import Batch, CheckResult, Issue, Security
from stock_ingest.providers import ProviderError
from stock_ingest.transport import SourceError


def test_init_database_rejects_unrelated_targets_before_connecting(monkeypatch):
    monkeypatch.setattr(cli.psycopg, "connect", lambda **kw: pytest.fail("unexpected connection"))
    for dsn in ("dbname=postgres", "dbname=other", "host=example.invalid"):
        with pytest.raises(ValueError, match="dedicated stock_ingest"):
            cli.init_database(SimpleNamespace(database_dsn=dsn))


class Provider:
    def __init__(self, errors):
        self.errors = list(errors)
        self.calls = 0

    def fetch(self, *args):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return Batch("test", "sz.000001", [], [])


def test_transient_provider_failure_retries_and_retains_diagnostic():
    provider = Provider([SourceError("timeout")])
    result, failures, error = fetch_source(SimpleNamespace(raw_ids=[]), provider, "sz.000001", date(2026,6,1), date(2026,6,2), 2)
    assert result is not None and error is None and provider.calls == 2
    assert failures[0]["attempt"] == 1
    assert failures[0]["retryable"] is True
    assert failures[0]["http_status"] is None


def test_parse_errors_and_server_limits_are_never_retried():
    for initial in [ValueError("wrong identity"), SourceError("limited", http_status=429),
                    SourceError("later", http_status=503, retry_after="60")]:
        provider = Provider([initial])
        result, failures, error = fetch_source(SimpleNamespace(raw_ids=[]), provider, "sz.000001", date(2026,6,1), date(2026,6,2), 2)
        assert result is None and provider.calls == 1 and error is initial


@pytest.mark.parametrize("value, expected", [
    ("60", 60.0), ("0", 0.0), ("-3", 0.0),
    ("Thu, 01 Oct 2026 13:00:30 GMT", 30.0),
    ("Thu, 01 Oct 2026 12:59:30 GMT", 0.0),
    ("not a date", None), ("nan", None), ("inf", None), (None, None), ("", None),
])
def test_retry_after_supports_seconds_and_http_dates(value, expected):
    assert retry_after_seconds(value, now=datetime(2026, 10, 1, 13, tzinfo=timezone.utc)) == expected


@pytest.mark.parametrize("error, restartable, reason", [
    (SourceError("rate limited", http_status=429), True, "source_rate_limited"),
    (SourceError("server", http_status=503), True, "source_http_error"),
    (SourceError("later", http_status=503, retry_after="60"), True, "source_retry_after"),
    (SourceError("forbidden", http_status=403, retry_after="60"), False, "source_access_denied"),
    (SourceError("unauthorized", http_status=401), False, "source_access_denied"),
    (SourceError("bad request", http_status=400), False, "source_http_error"),
    (SourceError("Unsupported redirect scheme"), False, "source_redirect_error"),
    (ValueError("config"), False, "configuration_or_data_error"),
    (ProviderError("bad OHLC"), False, "configuration_or_data_error"),
    (Timeout(".collector.lock"), False, "collector_lock_conflict"),
    (KeyboardInterrupt(), False, "user_interrupted"),
    (psycopg.OperationalError("connection closed"), True, "database_connection_error"),
    (psycopg.InterfaceError("connection closed"), True, "database_connection_error"),
    (psycopg.ProgrammingError("undefined table"), False, "database_error"),
    (PermissionError("busy file"), True, "local_io_error"),
    (RuntimeError("unexpected"), True, "unexpected_error"),
])
def test_exit_failure_policy(error, restartable, reason):
    policy = failure_policy(error)
    assert policy["restartable"] is restartable
    assert policy["stop_reason"] == reason


def test_wrapped_sdk_parse_error_never_retries_or_restarts():
    error = SourceError("baostock/query: Malformed protocol header")
    error.__cause__ = ProviderError("Malformed protocol header")
    provider = Provider([error])
    _, failures, actual = fetch_source(SimpleNamespace(raw_ids=[]), provider, "sz.000001",
                                        date(2026, 6, 1), date(2026, 6, 2), 2)
    assert actual is error and provider.calls == 1
    assert failures[0]["retryable"] is False
    assert failures[0]["stop_reason"] == "source_parse_error"


def test_rate_limit_diagnostic_preserves_daemon_retry_hint():
    provider = Provider([SourceError("limited", http_status=429, retry_after="120")])
    _, failures, _ = fetch_source(SimpleNamespace(raw_ids=[]), provider, "sz.000001",
                                  date(2026, 6, 1), date(2026, 6, 2), 2)
    assert provider.calls == 1
    assert failures[0]["http_status"] == 429
    assert failures[0]["retry_after"] == "120"
    assert failures[0]["retry_after_seconds"] == 120.0
    assert failures[0]["retryable"] is True


@pytest.mark.parametrize("source_error, industry_status, conflict, restartable, reason", [
    (None, "mapped", False, False, "completed"),
    (None, "missing", False, False, "pending_data_review"),
    (None, "mapped", True, False, "pending_data_review"),
    (ProviderError("parse failure"), "mapped", False, False, "permanent_source_failures"),
    (SourceError("socket timeout"), "mapped", False, True, "transient_source_failures"),
    (SourceError("socket timeout"), "missing", True, True, "transient_source_failures"),
    (SourceError("forbidden", http_status=403), "mapped", False, False, "permanent_source_failures"),
    (SourceError("limited", http_status=429, retry_after="90"), "mapped", False, True, "transient_source_failures"),
])
def test_finished_run_restart_policy(monkeypatch, tmp_path, source_error, industry_status, conflict,
                                     restartable, reason):
    events, summaries = [], []
    symbol = "sz.000001"
    day = date(2026, 6, 1)
    config = SimpleNamespace(start_date=day, publication_cutoff=lambda: day,
                             data_dir=tmp_path, post_request_delay_seconds=1, http_proxy_mode="system",
                             source_attempts=2, daily_sources={"sz": ["tencent", "sina"]},
                             consecutive_failure_limit=3)
    db = SimpleNamespace(
        get_securities=lambda _: [Security(symbol, "sample")],
        get_industry_status=lambda _: {symbol: industry_status},
        next_start_dates=lambda *_: {symbol: day}, pending_symbols=lambda *_: [symbol],
        start_run=lambda *_: "test-run", save_result=lambda *_: None,
        finish_run=lambda run_id, status, summary: summaries.append((status, dict(summary))),
        get_summary=lambda _: {},
    )
    monkeypatch.setattr(cli, "BaoStockProvider", lambda *_: SimpleNamespace(last_raw_ids=[], close=lambda: None))
    monkeypatch.setattr(cli, "TencentProvider", lambda *_: SimpleNamespace(source="tencent"))
    monkeypatch.setattr(cli, "SinaProvider", lambda *_: SimpleNamespace(source="sina"))
    monkeypatch.setattr(cli, "trading_calendar", lambda *_: [day])
    monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append({"event": event, **fields}))

    def fetch(_transport, provider, *args):
        if source_error is not None and provider.source == "tencent":
            return None, [{"error": str(source_error)}], source_error
        return Batch(provider.source, symbol, [], []), [], None

    monkeypatch.setattr(cli, "fetch_source", fetch)
    monkeypatch.setattr(cli, "verify", lambda *_, **_kwargs: CheckResult(
        issues=[Issue(symbol, "numeric_conflict", {})] if conflict else [], expected_dates=[day]))
    result = cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
        symbols=None, start=None, end=day, refresh=False))
    event = next(event for event in events if event["event"] == "run_finished")
    assert event["restartable"] is restartable
    assert event["stop_reason"] == reason
    assert summaries[-1][1]["restartable"] is restartable
    assert result == (0 if reason == "completed" else 2)
    if getattr(source_error, "retry_after", None):
        assert event["retry_after_seconds"] == 90.0


@pytest.mark.parametrize("error", [ValueError("bad config"), PermissionError("busy"),
                                  psycopg.OperationalError("offline"), KeyboardInterrupt()])
def test_main_failure_emits_restart_contract(monkeypatch, capsys, error):
    def fail(*_):
        raise error
    monkeypatch.setattr(cli.Config, "load", fail)
    code = cli.main(["collect"])
    event = json.loads(capsys.readouterr().out)
    assert event["restartable"] == failure_policy(error)["restartable"]
    assert event["stop_reason"] == failure_policy(error)["stop_reason"]
    assert code == (130 if isinstance(error, KeyboardInterrupt) else 2)


def test_invalid_command_arguments_cannot_restart(capsys):
    assert cli.main(["collect", "--start", "wrong-date"]) == 2
    event = json.loads(capsys.readouterr().out)
    assert event["restartable"] is False
    assert event["stop_reason"] == "configuration_error"


@pytest.mark.parametrize("error", [FileNotFoundError("missing config"), KeyError("start_date"),
                                  AttributeError("JSON config is not an object")])
def test_missing_or_malformed_config_cannot_restart(monkeypatch, capsys, error):
    def fail(*_):
        raise error
    monkeypatch.setattr(cli.Config, "load", fail)
    assert cli.main(["collect"]) == 2
    event = json.loads(capsys.readouterr().out)
    assert event["restartable"] is False
    assert event["stop_reason"] == "configuration_or_data_error"


def test_calendar_cache_requires_coverage_and_intact_source(tmp_path):
    import pytest
    from stock_ingest.cli import trading_calendar
    from stock_ingest.transport import Transport
    transport = Transport(tmp_path)
    raw_id = transport.archive("baostock", "calendar", {}, b"validated source")
    config = SimpleNamespace(data_dir=tmp_path, source_attempts=2)
    class Calendar:
        last_raw_ids = [raw_id]
        calls = 0
        def trading_dates(self, start, end):
            self.calls += 1
            return [date(2026, 6, 1)]
    bao = Calendar()
    args = (config, transport, bao, date(2026, 6, 1), date(2026, 6, 2))
    assert trading_calendar(*args) == [date(2026, 6, 1)]
    assert trading_calendar(*args) == [date(2026, 6, 1)]
    assert bao.calls == 1
    trading_calendar(config, transport, bao, date(2026, 6, 1), date(2026, 6, 3))
    assert bao.calls == 2
    (transport.raw_dir / f"{raw_id}.bin").write_bytes(b"damaged")
    with pytest.raises(ValueError, match="hash mismatch"):
        trading_calendar(*args)
