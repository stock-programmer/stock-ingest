from copy import deepcopy
from datetime import date
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from stock_ingest.fallback import fetch_windows, pending_windows
from stock_ingest.models import Bar, Batch, CheckResult, Issue
from stock_ingest.providers import ProviderError, SohuProvider
from stock_ingest.transport import SourceError, Transport


SYMBOL = "bj.920008"
START, END = date(2026, 6, 1), date(2026, 9, 30)
DAYS = [date(2026, 6, day) for day in (1, 2, 3, 4, 5, 8, 9)]
WINDOWS = [(DAYS[1], DAYS[1]), (DAYS[4], DAYS[5]), (DAYS[6], DAYS[6])]


def batch(day, *, source="eastmoney", symbol=SYMBOL, raw_id=None, **metadata):
    bar = Bar(day, *(Decimal(value) for value in ("10", "11", "9", "10")),
              Decimal("100"), Decimal("1000"))
    return Batch(source, symbol, [bar], [raw_id or f"raw-{day}"], {
        "source_family": source, "adjustment": "unadjusted", "currency": "CNY",
        "source_volume_unit": "hand_100_shares", "source_amount_unit": "CNY",
        "volume_resolution": "100", "amount_resolution": "0.01",
        "requested_start": str(day), "requested_end": str(day), "returned_rows": 1,
        **metadata,
    })


def test_only_unchecked_dates_grouped_by_expected_adjacency():
    result = CheckResult(expected_dates=DAYS, checked_dates=[DAYS[0], DAYS[2], DAYS[3]])
    assert pending_windows(result, START, END) == [(DAYS[1], DAYS[1]), (DAYS[4], DAYS[6])]


def test_checked_date_separates_windows_but_weekend_does_not():
    result = CheckResult(expected_dates=DAYS, checked_dates=[DAYS[0], DAYS[1], DAYS[2], DAYS[6]])
    assert pending_windows(result, START, END) == [(DAYS[3], DAYS[5])]


@pytest.mark.parametrize("expected", [DAYS, [DAYS[2]]])
def test_no_checked_expected_dates_uses_original_window(expected):
    assert pending_windows(CheckResult(expected_dates=expected), START, END) == [(START, END)]


def test_global_error_expands_even_if_all_days_checked():
    result = CheckResult(expected_dates=DAYS, checked_dates=DAYS,
                         issues=[Issue(SYMBOL, "invalid_identity", {})])
    assert pending_windows(result, START, END) == [(START, END)]


def test_warning_does_not_expand_and_no_pending_means_no_requests():
    result = CheckResult(expected_dates=DAYS, checked_dates=DAYS,
                         issues=[Issue(SYMBOL, "source_excluded", {}, severity="warning")])
    assert pending_windows(result, START, END) == []
    assert pending_windows(CheckResult(), START, END) == []
    assert fetch_windows(lambda *_: pytest.fail("Unexpected request"), None, None, SYMBOL, [], 2) == (None, [], None)


def test_expected_dates_sorted_deduplicated_and_bounded():
    result = CheckResult(expected_dates=[END, *reversed(DAYS), DAYS[1], date(2027, 1, 1)],
                         checked_dates=[DAYS[0], *DAYS[2:]])
    assert pending_windows(result, START, END) == [(DAYS[1], DAYS[1]), (END, END)]


def test_successful_windows_merge_provenance_and_stable_metadata_without_mutation():
    values = [batch(day, raw_id="same" if index < 2 else "last")
              for index, day in enumerate([DAYS[1], DAYS[4], DAYS[6]])]
    original = deepcopy(values)
    calls = []
    def fetch(*args):
        calls.append(args)
        return values[len(calls) - 1], [], None
    transport, provider = object(), object()
    result, failures, error = fetch_windows(fetch, transport, provider, SYMBOL, WINDOWS, 3)
    assert error is None and failures == []
    assert calls == [(transport, provider, SYMBOL, start, end, 3) for start, end in WINDOWS]
    assert [bar.date for bar in result.bars] == [DAYS[1], DAYS[4], DAYS[6]]
    assert result.raw_ids == ["same", "last"]
    assert result.metadata["source_family"] == "eastmoney"
    assert result.metadata["volume_resolution"] == "100"
    assert result.metadata["source_volume_unit"] == "hand_100_shares"
    assert result.metadata["requested_start"] == str(DAYS[1])
    assert result.metadata["requested_end"] == str(DAYS[6])
    assert result.metadata["requested_windows"] == result.metadata["completed_windows"]
    assert result.metadata["returned_rows"] == 3
    assert result.metadata["window_incomplete"] is False
    assert values == original


def test_partial_failure_keeps_successes_and_marks_failed_window_without_later_fetch():
    error = SourceError("connection reset", "failed-raw")
    attempts = [{"attempt": 1, "raw_ids": ["failed-raw"], "retryable": True}]
    responses = iter([(batch(DAYS[1]), [], None), (None, attempts, error)])
    calls = []
    def fetch(*args):
        calls.append(args)
        return next(responses)
    result, failures, returned_error = fetch_windows(fetch, None, None, SYMBOL, WINDOWS, 2)
    assert len(calls) == 2 and returned_error is error
    assert [bar.date for bar in result.bars] == [DAYS[1]]
    assert result.metadata["completed_windows"] == [{"start": str(DAYS[1]), "end": str(DAYS[1])}]
    assert result.metadata["window_incomplete"] is True
    assert result.metadata["failed_window"] == {"start": str(DAYS[4]), "end": str(DAYS[5])}
    assert failures[0]["window"] == result.metadata["failed_window"]
    assert failures[0]["window_index"] == 2
    assert failures[0]["raw_ids"] == ["failed-raw"]
    assert "window" not in attempts[0]


def test_first_window_failure_returns_no_batch():
    error = SourceError("timeout")
    result, failures, returned_error = fetch_windows(
        lambda *_: (None, [{"error": "timeout"}], error), None, None, SYMBOL, WINDOWS, 2)
    assert result is None and returned_error is error
    assert len(failures) == 1 and failures[0]["window_index"] == 1


@pytest.mark.parametrize("changes", [
    {"source": "other"}, {"symbol": "bj.920009"}, {"source_family": "other"},
    {"adjustment": "forward"}, {"currency": "USD"}, {"volume_resolution": "1"},
    {"amount_resolution": "1"}, {"source_volume_unit": "share"},
    {"source_amount_unit": "10000_CNY"},
])
def test_identity_or_metadata_change_rejects_only_inconsistent_window(changes):
    responses = iter([(batch(DAYS[1]), [], None), (batch(DAYS[4], **changes), [], None)])
    result, failures, error = fetch_windows(lambda *_: next(responses), None, None, SYMBOL, WINDOWS, 2)
    assert isinstance(error, ProviderError)
    assert [bar.date for bar in result.bars] == [DAYS[1]]
    assert failures[-1]["retryable"] is False
    assert failures[-1]["raw_ids"] == [f"raw-{DAYS[4]}"]


def test_real_fetch_source_retains_gate_hash_checks_and_bounded_retries(tmp_path):
    from stock_ingest.cli import fetch_source
    transport = Transport(tmp_path)
    sleeps, calls = [], []
    transport.gate.sleep = sleeps.append
    def fetch(symbol, start, end):
        def request():
            calls.append(start)
            if len(calls) == 1:
                raise OSError("temporary disconnect")
            return b"actual source evidence"
        _, raw_id = transport.call("eastmoney", "test", {"start": str(start)}, request)
        return batch(start, raw_id=raw_id)
    result, failures, error = fetch_windows(fetch_source, transport, SimpleNamespace(fetch=fetch),
                                           SYMBOL, WINDOWS[:2], 2)
    assert error is None
    assert calls == [DAYS[1], DAYS[1], DAYS[4]]
    assert sleeps == [1, 1, 1]
    assert len(result.raw_ids) == 2 and len(transport.raw_ids) == 3
    assert failures[0]["window_index"] == 1 and failures[0]["retryable"] is True
    for raw_id in result.raw_ids:
        assert (transport.raw_dir / f"{raw_id}.bin").read_bytes() == b"actual source evidence"


def test_real_fetch_source_corrupt_hash_stops_later_windows(tmp_path):
    from stock_ingest.cli import fetch_source
    transport = Transport(tmp_path)
    transport.gate.sleep = lambda _: None
    calls = []
    def fetch(symbol, start, end):
        calls.append(start)
        _, raw_id = transport.call("eastmoney", "test", {}, lambda: b"evidence")
        if len(calls) == 2:
            (transport.raw_dir / f"{raw_id}.bin").write_bytes(b"tampered")
        return batch(start, raw_id=raw_id)
    # Local evidence corruption stops collection; another market provider must
    # not turn a damaged archive into an ordinary source-fallback warning.
    with pytest.raises(ValueError, match="hash mismatch"):
        fetch_windows(fetch_source, transport, SimpleNamespace(fetch=fetch), SYMBOL, WINDOWS, 2)
    assert len(calls) == 2 and len(transport.raw_ids) == 2


def test_real_sohu_provider_can_merge_different_date_windows(tmp_path):
    from stock_ingest.cli import fetch_source

    class FakeTransport(Transport):
        def __init__(self):
            super().__init__(tmp_path)
            self.calls = []

        def get(self, url, params=None, headers=None):
            self.calls.append(params.copy())
            day = date.fromisoformat(params["start"]).isoformat()
            payload = [{"status": 0, "code": params["code"], "hq": [
                [day, "10", "10", "0", "0%", "9", "11", "100", "10"]]}]
            body = json.dumps(payload).encode()
            return body, self.archive("sohu", "GET", params, body)

    transport = FakeTransport()
    windows = [(DAYS[1], DAYS[1]), (DAYS[5], DAYS[5])]
    result, failures, error = fetch_windows(fetch_source, transport, SohuProvider(transport),
                                           "sh.600000", windows, 2)
    assert error is None and failures == []
    assert [call["start"] for call in transport.calls] == ["20260602", "20260608"]
    assert [bar.date for bar in result.bars] == [DAYS[1], DAYS[5]]
    assert result.raw_ids == transport.raw_ids and len(result.raw_ids) == 2
    assert result.metadata["source_family"] == "sohu"
    assert result.metadata["adjustment"] == "unadjusted"
    assert result.metadata["identity_check"] == "response_cn_code"
    assert result.metadata["source_volume_unit"] == "hand_100_shares"
    assert result.metadata["source_amount_unit"] == "10000_CNY"
    assert [window["requested_start"] for window in result.metadata["request_windows"]] == [
        "2026-06-02", "2026-06-08"]


@pytest.mark.parametrize("windows", [[(END, START)], [(DAYS[1], DAYS[4]), (DAYS[4], DAYS[5])]])
def test_invalid_plan_fails_before_requests(windows):
    with pytest.raises(ValueError):
        fetch_windows(lambda *_: pytest.fail("Unexpected request"), None, None, SYMBOL, windows, 2)
