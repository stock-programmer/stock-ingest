"""Source failures must trigger independent backups before a qfq scope stops."""
from types import SimpleNamespace
from decimal import Decimal

import pytest

from stock_ingest import qfq
from stock_ingest.cli import failure_policy
from stock_ingest.providers import ProviderError
from stock_ingest.transport import SourceError
from test_qfq import DAY, NEXT, SYMBOL, SECURITY, MemoryDB, bar, batch


ORDER = ["baostock", "sina", "tencent", "eastmoney"]
CONFIG = SimpleNamespace(qfq_sources={"sh": ORDER[:2]}, qfq_fallback_sources={"sh": ORDER[2:]}, source_attempts=2)


def observation(source, rows=None):
    value = batch(source, rows)
    if source == "baostock":
        value.metadata.update(price_basis_check="each_row_adjustflag_2", requested_adjustflag="2")
    elif source == "sina":
        value.metadata.update(price_basis_check="sina_qfq_factor", factor_raw_ids=["factor-sina"])
    elif source == "sohu":
        value.metadata.update(price_basis_check="sohu_qfq_contract", requested_adjust="qfq")
    return value


def run(monkeypatch, responses, close_errors=None, closed_out=None):
    import stock_ingest.qfq_extra as extra
    closed = closed_out if closed_out is not None else []
    def close(source):
        closed.append(source)
        if source in (close_errors or {}):
            raise close_errors[source]
    monkeypatch.setattr(extra, "extra_qfq_providers", lambda transport: {
        source: SimpleNamespace(source=source, close=lambda source=source: close(source))
        for source in ORDER[:2]})
    calls = []
    db = MemoryDB()
    def fetch(transport, provider, *args):
        source = provider.source
        calls.append(source)
        value = responses.get(source, observation(source))
        if isinstance(value, Exception):
            return None, [{"error": str(value), "raw_ids": ["failed-" + source]}], value
        return value, [], None
    result = qfq.collect_qfq_security(CONFIG, db, object(), SECURITY, [DAY], DAY, DAY, "run",
                                      fetch_source=fetch, failure_policy=failure_policy)
    assert set(closed) == set(ORDER[:2])
    return result, calls, db


def test_healthy_primary_and_first_witness_skip_unused_backups(monkeypatch):
    result, calls, db = run(monkeypatch, {})
    assert calls == ORDER[:2] and result["status"] == "VERIFIED"
    assert db.daily[DAY]["quality"]["price_check"]["witness_sources"] == ["baostock", "sina"]


@pytest.mark.parametrize("failure", [SourceError("timeout"), SourceError("403", http_status=403),
                                   SourceError("429", http_status=429, retry_after="60")])
def test_failed_primary_uses_next_witness_and_diagnostics_do_not_block_publication(monkeypatch, failure):
    result, calls, db = run(monkeypatch, {"baostock": failure})
    assert calls == ORDER[:3]
    assert result["status"] == "VERIFIED" and result["source_failures"] == 1
    assert result["errors"] == 0 and result["warnings"] >= 1
    assert not result["retryable"] and not result["unresolved_source_failure"]
    assert result["stop_policy"] is None and result["failure_details"][0]["failure_scope"] == "source"
    assert db.daily[DAY]["quality"]["price_check"]["selected_source"] == "sina"


def test_conflict_requests_third_source_and_reuses_strict_majority(monkeypatch):
    result, calls, db = run(monkeypatch, {"baostock": observation("baostock", [bar(value="30")])})
    assert calls == ORDER[:3] and result["status"] == "VERIFIED"
    proof = db.daily[DAY]["quality"]["price_check"]
    assert proof["supporting_sources"] == ["sina", "tencent"]
    assert proof["dissenting_sources"] == ["baostock"]


def test_every_available_source_is_attempted_before_insufficient_evidence(monkeypatch):
    result, calls, db = run(monkeypatch, {source: SourceError("offline") for source in ORDER[1:]})
    assert calls == ORDER and result["attempted_sources"] == ORDER
    assert result["status"] == "PENDING" and result["retryable"] and result["unresolved_source_failure"]
    assert not db.daily


def test_malformed_supplier_can_be_replaced_by_two_valid_independent_sources(monkeypatch):
    invalid = observation("baostock")
    invalid.metadata["adjustment"] = "unadjusted"
    result, calls, db = run(monkeypatch, {"baostock": invalid})
    assert calls == ORDER[:3] and result["status"] == "VERIFIED"
    assert any(issue["kind"] == "invalid_source_contract" for issue in result["report"]["issues"])


def test_source_parser_failure_does_not_skip_remaining_sources(monkeypatch):
    result, calls, _ = run(monkeypatch, {"baostock": ProviderError("invalid payload"), "sina": SourceError("offline")})
    assert calls == ORDER and result["status"] == "VERIFIED"


def test_logout_network_failure_does_not_cancel_verified_prices_or_skip_other_cleanup(monkeypatch):
    result, calls, db = run(monkeypatch, {}, close_errors={"baostock": SourceError("logout connection lost")})
    assert result["status"] == "VERIFIED" and db.daily
    assert result["report"]["cleanup_failures"][0]["source"] == "baostock"


def test_cleanup_local_failure_preserves_original_error_and_closes_all_suppliers(monkeypatch):
    closed = []
    with pytest.raises(ValueError, match="archive hash mismatch"):
        run(monkeypatch, {"baostock": ValueError("archive hash mismatch")},
            close_errors={"baostock": OSError("cleanup disk denied")}, closed_out=closed)
    assert closed == ["baostock", "sina"]


def test_local_cleanup_failure_remains_fatal_after_all_other_suppliers_close(monkeypatch):
    closed = []
    with pytest.raises(OSError, match="cleanup disk denied"):
        run(monkeypatch, {}, close_errors={"baostock": OSError("cleanup disk denied")}, closed_out=closed)
    assert closed == ["baostock", "sina"]


def test_four_source_two_to_two_conflict_uses_tencent_pair_and_records_evidence():
    from stock_ingest.validation import ohlc_majority
    batches = [observation(source, [bar(value="12" if index < 2 else "30")]) for index, source in enumerate(ORDER)]
    values = {value.source: tuple(getattr(value.bars[0], field) for field in qfq.PRICE_FIELDS) for value in batches}
    assert ohlc_majority(values, {source: source for source in ORDER}) is None  # Raw rules stay strict.
    report = qfq._save_snapshot(MemoryDB(), SECURITY, batches, [DAY], DAY, DAY, "run", [])
    assert report["status"] == "VERIFIED" and report["verified_rows"] == 1
    proof = report["field_checks"][str(DAY)]
    assert proof["arbitration_level"] == "independent_pair"
    assert proof["arbitration_reason"] == "tencent_pair_priority"
    assert proof["selected_source"] == "tencent" and proof["cross_verified"]
    assert proof["supporting_sources"] == ["tencent", "eastmoney"]
    assert proof["source_values"]["baostock"] == ["12", "13", "11", "12"]
    assert proof["source_values"]["tencent"] == ["30", "31", "29", "30"]
    assert report["arbitration_counts"] == {"independent_pair": 1}
    assert all(issue["severity"] == "warning" for issue in report["issues"])
    assert report["source_raw_ids"]["tencent"] == ["raw-tencent"]


def test_strict_majority_has_priority_over_tencent_pair():
    order = ["tencent", "eastmoney", "baostock", "sina", "sohu"]
    batches = [observation(source, [bar(value="30" if index < 2 else "12")])
               for index, source in enumerate(order)]
    checks = {}
    verified, checked, issues = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set(), checks)
    assert checked == [DAY] and verified[0].close == 12
    assert checks[str(DAY)]["arbitration_level"] == "strict_majority"
    assert checks[str(DAY)]["supporting_sources"] == ["baostock", "sina", "sohu"]
    assert not any(issue["kind"] == "price_conflict_adjudicated" for issue in issues)


@pytest.mark.parametrize("order,expected", [
    (["baostock", "sina", "sohu", "eastmoney"], 12),
    (["sohu", "eastmoney", "baostock", "sina"], 30),
])
def test_pair_tie_without_tencent_uses_configured_source_order(order, expected):
    batches = [observation(source, [bar(value="12" if source in {"baostock", "sina"} else "30")])
               for source in order]
    checks = {}
    verified, checked, issues = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set(), checks)
    assert checked == [DAY] and verified[0].close == expected
    assert checks[str(DAY)]["selected_source"] == order[0]
    assert checks[str(DAY)]["arbitration_reason"] == "configured_source_order"
    assert not any(issue["severity"] == "error" for issue in issues)


def test_pair_outranks_tencent_singleton_after_all_backups_are_attempted(monkeypatch):
    responses = {source: observation(source, [bar(value=value)])
                 for source, value in zip(ORDER, ["30", "40", "12", "30"])}
    result, calls, db = run(monkeypatch, responses)
    assert calls == ORDER and result["status"] == "VERIFIED"
    assert db.daily[DAY]["close"] == 30
    proof = db.daily[DAY]["quality"]["price_check"]
    assert proof["arbitration_level"] == "independent_pair"
    assert proof["supporting_sources"] == ["baostock", "eastmoney"]


def test_all_different_uses_exact_tencent_value_with_explicit_warning_after_all_sources(monkeypatch):
    responses = {source: observation(source, [bar(value=value)])
                 for source, value in zip(ORDER, ["10.51", "10.52", "10.53", "10.54"])}
    result, calls, db = run(monkeypatch, responses)
    assert calls == ORDER and result["status"] == "VERIFIED"
    assert str(db.daily[DAY]["close"]) == "10.53"
    proof = db.daily[DAY]["quality"]["price_check"]
    assert proof["status"] == "accepted_with_warning" and not proof["cross_verified"]
    assert proof["arbitration_level"] == "tencent_fallback"
    assert proof["supporting_sources"] == proof["witness_sources"] == ["tencent"]
    assert proof["supporting_family_count"] == 1 and len(proof["valid_sources"]) == 4
    issue = next(issue for issue in result["report"]["issues"] if issue["kind"] == "price_conflict_adjudicated")
    assert issue["severity"] == "warning"
    assert issue["detail"]["source_values"] == proof["source_values"]
    assert result["report"]["arbitration_counts"] == {"tencent_fallback": 1}


def test_same_open_but_different_ohlc_is_not_an_agreeing_pair():
    from dataclasses import replace
    batches = [observation("baostock", [bar()]),
               observation("sina", [replace(bar(), high=bar().high + 1)]),
               observation("tencent", [replace(bar(), low=bar().low - 1)])]
    checks = {}
    verified, _, _ = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set(), checks)
    assert verified[0].low == 10
    assert checks[str(DAY)]["arbitration_level"] == "tencent_fallback"


@pytest.mark.parametrize("peer", [None, "invalid_contract", "missing_row", "invalid_row"])
def test_complete_tencent_resolves_missing_independent_observation_with_warning(peer):
    from dataclasses import replace
    batches = [observation("tencent")]
    if peer is not None:
        other = observation("sina", [] if peer == "missing_row" else [bar()])
        if peer == "invalid_contract":
            other.metadata["adjustment"] = "unadjusted"
        elif peer == "invalid_row":
            other.bars = [replace(bar(), high=bar().low)]
        batches.append(other)
    checks = {}
    verified, checked, issues = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set(), checks)
    assert verified == batches[0].bars and checked == [DAY]
    assert not any(issue["severity"] == "error" for issue in issues)
    assert any(issue["kind"] == "missing_session" and issue["original_severity"] == "error"
               and issue["resolved_by"] == "tencent_snapshot_fallback" for issue in issues)
    assert checks[str(DAY)]["selected_source"] == "tencent"
    assert not checks[str(DAY)]["cross_verified"]
    strict = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set(), allow_degraded=False)
    assert not strict[0] and not strict[1]


@pytest.mark.parametrize("invalid", ["missing", "contract", "row"])
def test_disagreeing_sources_cannot_use_invalid_tencent_fallback(invalid):
    from dataclasses import replace
    batches = [observation("baostock", [bar(value="12")]), observation("sina", [bar(value="30")])]
    if invalid != "missing":
        tencent = observation("tencent")
        if invalid == "contract":
            tencent.metadata["requested_adjust"] = "hfq"
        else:
            tencent.bars = [replace(bar(), high=bar().low)]
        batches.append(tencent)
    verified, checked, issues = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set())
    assert not verified and not checked
    assert any(issue["kind"] == "price_conflict" for issue in issues)


def test_only_rounding_not_a_loose_price_tolerance():
    batches = [observation("baostock", [bar(value="10.51")]), observation("sina", [bar(value="10.52")])]
    verified, checked, issues = qfq._validate(SECURITY, batches, [DAY], DAY, DAY, set())
    assert not verified and not checked and any(issue["kind"] == "price_conflict" for issue in issues)


def test_daily_majorities_cannot_splice_different_whole_window_anchors():
    from datetime import timedelta
    last = NEXT + timedelta(days=1)
    expected = [DAY, NEXT, last]
    rows = {"baostock": [bar(DAY), bar(NEXT, "30"), bar(last)],
            "sina": [bar(DAY), bar(NEXT), bar(last, "30")],
            "tencent": [bar(DAY, "30"), bar(NEXT), bar(last)]}
    batches = [observation(source, values) for source, values in rows.items()]
    for value in batches:
        value.metadata["requested_end"] = str(last)
    verified, checked, issues = qfq._validate(SECURITY, batches, expected, DAY, last, set())
    assert checked == expected
    assert verified == rows["tencent"]
    assert not any(issue["severity"] == "error" for issue in issues)
    assert any(issue["kind"] == "inconsistent_snapshot_basis" and issue["severity"] == "warning"
               for issue in issues)


def test_inconsistent_daily_pairs_publish_one_complete_tencent_snapshot():
    rows = {"baostock": [bar(), bar(NEXT)], "sina": [bar(), bar(NEXT)],
            "tencent": [bar(value="30"), bar(NEXT, "40")],
            "eastmoney": [bar(value="30"), bar(NEXT, "50")]}
    batches = [observation(source, values) for source, values in rows.items()]
    for value in batches:
        value.metadata["requested_end"] = str(NEXT)
    db = MemoryDB()
    report = qfq._save_snapshot(db, SECURITY, batches, [DAY, NEXT], DAY, NEXT, "run", [])
    assert report["status"] == "VERIFIED" and report["verified_rows"] == 2
    assert db.daily[DAY]["close"] == 30 and db.daily[NEXT]["close"] == 40
    assert report["arbitration_counts"] == {"tencent_snapshot_fallback": 2}
    assert report["field_checks"][str(NEXT)]["prior_arbitration"]["selected_source"] == "baostock"
    assert not report["field_checks"][str(NEXT)]["cross_verified"]
    issue = next(issue for issue in report["issues"] if issue["kind"] == "inconsistent_snapshot_basis")
    assert issue["severity"] == "warning" and issue["original_severity"] == "error"
    assert issue["detail"]["source_unsupported_dates"] == {
        "baostock": [str(DAY)], "sina": [str(DAY)],
        "tencent": [str(NEXT)], "eastmoney": [str(NEXT)]}


@pytest.mark.parametrize("problem", ["missing_day", "duplicate_day", "invalid_ohlc", "wrong_basis"])
def test_incomplete_or_invalid_tencent_never_resolves_unpublished_snapshot(problem):
    from dataclasses import replace
    value = observation("tencent", [bar(), bar(NEXT)])
    value.metadata["requested_end"] = str(NEXT)
    if problem == "missing_day":
        value.bars.pop()
    elif problem == "duplicate_day":
        value.bars.append(value.bars[-1])
    elif problem == "invalid_ohlc":
        value.bars[-1] = replace(value.bars[-1], high=Decimal("0"))
    else:
        value.metadata["requested_adjust"] = "hfq"
    report = qfq._save_snapshot(MemoryDB(), SECURITY, [value], [DAY, NEXT], DAY, NEXT, "run", [])
    assert report["status"] == "PENDING" and report["verified_rows"] == 0
    assert not any(issue["kind"] == "tencent_snapshot_fallback" for issue in report["issues"])


def test_tencent_fallback_retains_confirmed_suspension_without_inventing_prices():
    db = MemoryDB()
    db.suspended.add(NEXT)
    value = observation("tencent", [bar()])
    value.metadata["requested_end"] = str(NEXT)
    report = qfq._save_snapshot(db, SECURITY, [value], [DAY, NEXT], DAY, NEXT, "run", [])
    assert report["status"] == "VERIFIED" and set(db.daily) == {DAY}
    assert report["confirmed_suspensions"] == [str(NEXT)]
    assert report["field_checks"][str(NEXT)]["suspension_evidence"] == "verified_unadjusted_checkpoint"
    value.bars.append(bar(NEXT))
    conflict = qfq._save_snapshot(db, SECURITY, [value], [DAY, NEXT], DAY, NEXT, "run2", [])
    assert conflict["status"] == "PENDING" and set(db.daily) == {DAY}
