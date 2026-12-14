from copy import deepcopy
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
import json

import pytest

from stock_ingest import cli
from stock_ingest.config import Config
from stock_ingest.models import Bar, Batch, Security
from stock_ingest.providers import ProviderError
from stock_ingest.transport import SourceError

DAY = date(2026, 6, 1)
BJ, SH = "bj.920008", "sh.600001"


@pytest.fixture
def run_optional(monkeypatch, tmp_path):
    def run(*, symbols=(BJ,), optional=("bj",), known=(), refresh=False, conflicts=(),
            errors=None, industry_missing=()):
        calls, saved, reports, events, lookups = [], [], [], [], []
        config = SimpleNamespace(start_date=DAY, publication_cutoff=lambda: DAY, data_dir=tmp_path,
            post_request_delay_seconds=1, http_proxy_mode="direct", source_attempts=2,
            daily_sources={m: ["tencent", "sina"] for m in ("sh", "sz", "bj")},
            daily_fallback_sources={}, optional_markets=list(optional), consecutive_failure_limit=1)
        def pending(scope, start, end):
            lookups.append((scope, start, end))
            return [s for s in scope if s in known]
        db = SimpleNamespace(
            get_securities=lambda _: [Security(s, s) for s in symbols],
            get_industry_status=lambda scope: {s: "missing" if s in industry_missing else "mapped" for s in scope},
            next_start_dates=lambda scope, _: dict.fromkeys(scope, DAY),
            pending_symbols=lambda _s, _e, scope: scope, pending_checkpoint_symbols=pending,
            start_run=lambda *_: "optional-test",
            save_result=lambda _r, s, _p, _q, result, *_: saved.append((s, result)),
            save_multi_result=lambda _r, s, _b, result, *_: saved.append((s, result)),
            finish_run=lambda _r, status, summary: reports.append((status, deepcopy(summary))),
            get_summary=lambda _: {},
        )
        for name, source in [("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                             ("SinaProvider", "sina"), ("SohuProvider", "sohu"),
                             ("EastMoneyProvider", "eastmoney")]:
            monkeypatch.setattr(cli, name, lambda *_, source=source: SimpleNamespace(
                source=source, last_raw_ids=[], close=lambda: None))
        monkeypatch.setattr(cli, "trading_calendar", lambda *_: [DAY])
        monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append(dict(event=event, **fields)))
        def fetch(_t, provider, symbol, *_):
            calls.append((symbol, provider.source))
            error = (errors or {}).get((symbol, provider.source))
            if error:
                return None, [{"error": str(error)}], error
            close = "11" if symbol in conflicts and provider.source == "sina" else "10"
            return Batch(provider.source, symbol, [Bar(DAY, Decimal(10), Decimal(12), Decimal(9),
                Decimal(close), Decimal(100), Decimal(1000))], ["raw"], {"adjustment": "unadjusted"}), [], None
        monkeypatch.setattr(cli, "fetch_source", fetch)
        code = cli.collect(config, db, SimpleNamespace(), SimpleNamespace(
            symbols=None, start=None, end=DAY, refresh=refresh))
        return SimpleNamespace(code=code, calls=calls, saved=saved, events=events, lookups=lookups,
                               status=reports[-1][0], summary=reports[-1][1])
    return run


def test_known_optional_pending_skips_without_request_or_checkpoint_write(run_optional):
    r = run_optional(known=[BJ])
    assert r.code == 0 and r.calls == r.saved == []
    assert r.summary["deferred_symbols"] == [BJ] and r.summary["skipped"] == 1
    assert r.summary["retry_symbols"] == r.summary["review_symbols"] == []
    event = next(e for e in r.events if e["event"] == "security_skipped")
    assert event["reason"] == "optional_market_pending" and event["deferred"]


def test_new_optional_data_is_tried_and_true_errors_stay_in_storage_result(run_optional):
    r = run_optional(conflicts=[BJ])
    assert len(r.calls) == 2 and r.code == 0
    assert r.summary["errors"] == 0 and r.summary["validation_errors"] == 1
    assert r.summary["deferred_errors"] == 1 and r.summary["deferred_symbols"] == [BJ]
    assert any(i.severity == "error" for i in r.saved[0][1].issues)
    assert not r.saved[0][1].verified
    checked = next(e for e in r.events if e["event"] == "security_checked")
    assert checked["errors"] == 0 and checked["validation_errors"] == 1 and checked["deferred"]


def test_optional_failure_does_not_prevent_later_required_stock(run_optional):
    r = run_optional(symbols=[BJ, SH], errors={(BJ, "tencent"): ProviderError("bad response")})
    assert r.code == 0 and r.summary["processed"] == 2 and r.summary["unprocessed"] == 0
    assert (SH, "tencent") in r.calls


def test_shanghai_conflict_remains_blocking(run_optional):
    r = run_optional(symbols=[BJ, SH], conflicts=[BJ, SH])
    assert r.code == 2 and r.summary["errors"] == 1
    assert r.summary["review_symbols"] == [SH] and r.summary["deferred_symbols"] == [BJ]


def test_restore_required_policy_retries_previous_pending(run_optional):
    r = run_optional(optional=(), known=[BJ], conflicts=[BJ])
    assert len(r.calls) == 2 and r.code == 2 and r.summary["review_symbols"] == [BJ]
    assert r.summary["deferred_symbols"] == []


def test_refresh_forces_optional_revalidation(run_optional):
    r = run_optional(known=[BJ], refresh=True)
    assert r.code == 0 and len(r.calls) == 2 and r.summary["deferred_symbols"] == []
    assert r.saved[0][1].verified


def test_only_optional_industry_gap_does_not_block_scope(run_optional):
    r = run_optional(industry_missing=[BJ])
    assert r.code == 0 and r.summary["industry_pending"] == {}
    assert r.summary["optional_industry_pending"] == {BJ: "missing"}


def test_required_industry_gap_still_blocks_scope(run_optional):
    r = run_optional(symbols=[BJ, SH], industry_missing=[BJ, SH])
    assert r.code == 2 and r.summary["industry_pending"] == {SH: "missing"}


@pytest.mark.parametrize("status", [401, 403, 429])
def test_optional_source_access_failure_is_deferred_after_other_source_is_attempted(run_optional, status):
    r = run_optional(errors={(BJ, "tencent"): SourceError("blocked", http_status=status)})
    assert r.code == 0 and r.status == "completed"
    assert r.calls == [(BJ, "tencent"), (BJ, "sina")]
    assert r.summary["deferred_symbols"] == [BJ] and r.summary["deferred_errors"] > 0
    assert not r.saved[0][1].verified


@pytest.mark.parametrize("error", [PermissionError("archive unavailable"), ValueError("raw hash mismatch")])
def test_optional_policy_does_not_hide_local_or_evidence_failures(run_optional, error):
    with pytest.raises(type(error)):
        run_optional(errors={(BJ, "tencent"): error})


@pytest.mark.parametrize("value", [None, "bj", ["bj", "bj"], ["unknown"], [1]])
def test_optional_config_rejects_invalid_scope(tmp_path, value):
    p = tmp_path / "config.json"
    p.write_text(json.dumps({"start_date": str(DAY), "database_dsn": "postgresql://local/test",
                             "optional_markets": value}))
    with pytest.raises(ValueError, match="optional_markets"):
        Config.load(p)


def test_optional_policy_is_explicit_and_can_be_cleared(tmp_path):
    p = tmp_path / "config.json"
    data = {"start_date": str(DAY), "database_dsn": "postgresql://local/test"}
    for value in [[], ["bj"], []]:
        data["optional_markets"] = value
        p.write_text(json.dumps(data))
        assert Config.load(p).optional_markets == value
