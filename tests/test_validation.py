from dataclasses import replace
from datetime import date
from decimal import Decimal as D

import pytest

from stock_ingest.models import Bar, Batch, Security
from stock_ingest.validation import validate_amount_tolerance_cny, verify

DAY = date(2026, 6, 1)
STOCK = Security("sh.600519", "贵州茅台")


def batch(source, *, close="11", **changes):
    bar = Bar(DAY, D("10"), D("12"), D("9"), D(close), D("12345"), D("130000"), True)
    return Batch(source, STOCK.symbol, [replace(bar, **changes)], [source + "-raw"],
                 {"adjustment": "unadjusted", "volume_resolution": "1", "amount_resolution": "0.01"})


def check(a, b, stock=STOCK):
    return verify(stock, a, b, [DAY], DAY, DAY)


def test_exact_prices_required_and_single_cent_conflict_quarantined():
    assert len(check(batch("a"), batch("b")).verified) == 1
    result = check(batch("a"), batch("b", close="11.01"))
    assert not result.verified
    assert result.issues[0].kind == "price_conflict"


def test_same_source_or_adjusted_data_cannot_certify():
    assert not check(batch("a"), batch("a")).verified
    b = batch("b")
    b.metadata["adjustment"] = "qfq"
    assert check(batch("a"), b).issues[0].kind == "unknown_price_basis"


def test_missing_is_not_suspension_or_zero_fill():
    b = batch("b")
    b.bars = []
    r = check(batch("a"), b)
    assert r.issues[0].kind == "missing_session" and not r.checked_dates
    a = batch("a", is_trading=False, volume=D(0), amount=D(0))
    r = check(a, b)
    assert r.checked_dates == [DAY] and not r.verified
    assert r.issues[0].kind == "confirmed_suspension"


def test_duplicate_dates_even_identical_are_not_published():
    a = batch("a")
    a.bars *= 2
    r = check(a, batch("b"))
    assert not r.verified and r.issues[0].kind == "duplicate_date"


def test_rounding_allowed_only_with_declared_precision():
    a, b = batch("a"), batch("b", volume=D("12300"))
    b.metadata["volume_resolution"] = "100"
    r = check(a, b)
    assert r.verified[0].volume == D("12345")
    assert r.field_checks[DAY.isoformat()]["volume"]["status"] == "precision_consistent"
    b.metadata["volume_resolution"] = "1"
    assert not check(a, b).verified


def test_unverified_optional_fields_are_null_not_invented():
    r = check(batch("a"), batch("b", amount=None))
    assert r.verified[0].amount is None
    assert r.field_checks[DAY.isoformat()]["amount"] == "not_cross_verified"


def test_invalid_price_and_calendar_leak_rejected():
    assert not check(batch("a", high=D("9")), batch("b")).verified
    assert not check(batch("a", open=D("NaN")), batch("b")).verified
    r = verify(STOCK, batch("a"), batch("b"), [], DAY, DAY)
    assert not r.verified and any(i.kind == "unexpected_session" for i in r.issues)


def test_listing_date_limits_expected_sessions():
    stock = replace(STOCK, listed_date=date(2026, 6, 2))
    a, b = batch("a"), batch("b")
    a.bars = []; b.bars = []
    assert check(a, b, stock).expected_dates == []


def test_zero_volume_does_not_certify_a_flat_synthetic_session():
    r = check(batch("a", volume=D(0), amount=None, is_trading=None),
              batch("b", volume=D(0), amount=None, is_trading=None))
    assert not r.verified and not r.checked_dates
    assert r.issues[0].kind == "zero_activity_without_suspension_evidence"


def test_positive_amount_and_invalid_activity_cannot_certify_suspension():
    b = batch("b"); b.bars = []
    r = check(batch("a", volume=D(0), amount=D("1000"), is_trading=False), b)
    assert not r.checked_dates and r.issues[0].kind == "trade_status_conflict"
    r = check(batch("a", volume=D(0), amount=D("NaN"), is_trading=False), b)
    assert not r.checked_dates and r.issues[0].kind == "invalid_activity"


@pytest.mark.parametrize("difference,accepted", [
    ("999999.99", True), ("1000000", True), ("1000000.01", False),
])
def test_amount_tolerance_is_an_inclusive_yuan_limit(difference, accepted):
    left, right = batch("a", amount=D("2000000")), batch("b", amount=D("2000000") + D(difference))
    left.metadata["amount_resolution"] = "0.0001"
    result = verify(STOCK, left, right, [DAY], DAY, DAY, amount_tolerance_cny=D("1000000"))
    assert bool(result.verified) is accepted
    decision = (result.field_checks[str(DAY)]["amount"] if accepted else
                next(issue.detail for issue in result.issues if issue.kind == "numeric_conflict"))
    assert decision["tolerance_cny"] == "1000000"
    assert D(decision["difference"]) == D(difference)
    assert decision["source_values"] == {"a": "2000000", "b": str(D("2000000") + D(difference))}
    if accepted:
        assert result.verified[0].amount == D("2000000")
        assert decision["status"] == "tolerance_consistent"
        assert decision["selected_source"] == "a"
    else:
        assert decision["reason"] == "no_strict_majority"


def test_zero_amount_tolerance_keeps_precision_policy():
    a, b = batch("a", amount=D("1000")), batch("b", amount=D("1050"))
    b.metadata["amount_resolution"] = "100"
    old = verify(STOCK, a, b, [DAY], DAY, DAY)
    explicit_zero = verify(STOCK, a, b, [DAY], DAY, DAY, amount_tolerance_cny=D(0))
    assert old == explicit_zero and old.verified
    b.bars[0] = replace(b.bars[0], amount=D("1050.01"))
    assert not verify(STOCK, a, b, [DAY], DAY, DAY).verified


def test_amount_tolerance_does_not_override_other_fields_or_missing_values():
    for changed in (batch("b", close="11.01"), batch("b", volume=D("12346"))):
        result = verify(STOCK, batch("a"), changed, [DAY], DAY, DAY, amount_tolerance_cny=D("1000000"))
        assert not result.verified
    result = verify(STOCK, batch("a"), batch("b", amount=None), [DAY], DAY, DAY,
                    amount_tolerance_cny=D("1000000"))
    assert result.verified[0].amount is None
    assert result.field_checks[str(DAY)]["amount"]["status"] == "not_cross_verified"
    missing = verify(STOCK, batch("a"), None, [DAY], DAY, DAY, amount_tolerance_cny=D("1000000"))
    assert not missing.verified


def test_amount_policy_keeps_independent_source_requirement_for_direct_pair_calls():
    a, b = batch("a"), batch("b", amount=D("1000000"))
    a.metadata["source_family"] = b.metadata["source_family"] = "one-upstream"
    result = verify(STOCK, a, b, [DAY], DAY, DAY, amount_tolerance_cny=D("1000000"))
    assert not result.verified
    assert result.issues[0].kind == "same_source"


@pytest.mark.parametrize("invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity"), D("-0.01"), 1, "1000000"])
def test_amount_tolerance_rejects_invalid_policy_before_verification(invalid):
    with pytest.raises(ValueError, match="amount_tolerance_cny"):
        validate_amount_tolerance_cny(invalid)
    with pytest.raises(ValueError, match="amount_tolerance_cny"):
        verify(STOCK, None, None, [], DAY, DAY, amount_tolerance_cny=invalid)
