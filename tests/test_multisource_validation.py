"""Deterministic source-family adjudication, using only synthetic observations."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
from itertools import permutations

import pytest

from stock_ingest.models import Bar, Batch, Security
from stock_ingest.validation import MULTISOURCE_RULE_VERSION, ohlc_majority, verify, verify_many


DAY = date(2026, 6, 1)
SYMBOL = "sh.600001"
SECURITY = Security(SYMBOL, "sample")


def decimal(value):
    return None if value is None else Decimal(str(value))


def batch(source, *, price=10, ohlc=None, volume=1000, amount=10000,
          volume_resolution="1", amount_resolution="0.01", family=None,
          trading=True, missing=False):
    values = ohlc or (price, price + 2, price - 1, price + 1)
    bar = Bar(DAY, *(decimal(value) for value in values), decimal(volume), decimal(amount), trading)
    metadata = {"adjustment": "unadjusted", "volume_resolution": volume_resolution,
                "amount_resolution": amount_resolution}
    if family is not None:
        metadata["source_family"] = family
    return Batch(source, SYMBOL, [] if missing else [bar], ["raw-" + source], metadata)


def checked(batches):
    return verify_many(SECURITY, batches, [DAY], DAY, DAY)


def kinds(result, severity="error"):
    return [issue.kind for issue in result.issues if issue.severity == severity]


def proof(result):
    return result.field_checks[DAY.isoformat()]


def test_two_of_three_independent_sources_resolve_price_dissent_and_keep_evidence():
    result = checked([batch("a"), batch("b"), batch("c", price=12)])
    assert len(result.verified) == 1
    assert result.verified[0].open == Decimal(10)
    assert kinds(result) == []
    assert "price_dissent_resolved" in kinds(result, "warning")
    decision = proof(result)
    assert decision["rule_version"] == MULTISOURCE_RULE_VERSION
    assert decision["sources"] == ["a", "b", "c"]
    assert decision["valid_sources"] == ["a", "b", "c"]
    assert decision["supporting_sources"] == ["a", "b"]
    assert decision["dissenting_sources"] == ["c"]
    assert decision["witness_sources"] == ["a", "b"]


@pytest.mark.parametrize("prices", [(10, 10, 12, 12), (10, 10, 12, 14)])
def test_four_source_tie_or_plurality_is_not_a_strict_majority(prices):
    result = checked([batch(source, price=price) for source, price in zip("abcd", prices)])
    assert result.verified == []
    assert result.checked_dates == []
    assert "price_conflict" in kinds(result)


def test_per_field_price_majorities_cannot_manufacture_an_ohlc_tuple():
    rows = [(10, 14, 8, 11), (10, 15, 7, 11), (12, 14, 7, 11)]
    result = checked([batch(source, ohlc=values) for source, values in zip("abc", rows)])
    assert not result.verified
    assert "price_conflict" in kinds(result)


def test_source_aliases_do_not_create_independent_votes_or_witnesses():
    result = checked([batch("a", family="shared"), batch("b", family="shared"), batch("c", price=12)])
    assert not result.verified
    assert proof(result)["voting_family_count"] == 2
    resolved = checked([batch("a", family="shared"), batch("b", family="shared"),
                        batch("c", price=12), batch("d")])
    assert len(resolved.verified) == 1
    assert proof(resolved)["supporting_sources"] == ["a", "b", "d"]
    assert proof(resolved)["witness_sources"] == ["a", "d"]


def test_internally_inconsistent_family_cannot_choose_a_convenient_member():
    result = checked([batch("a", family="shared"), batch("b", family="shared", price=12), batch("c")])
    assert not result.verified
    assert "price_conflict" in kinds(result)


def test_shared_price_voter_can_handle_validated_qfq_tuples_without_raw_price_policy():
    qfq = tuple(map(Decimal, ("-2", "-1", "-3", "-1.5")))
    dissent = tuple(map(Decimal, ("2", "3", "1", "2.5")))
    winner = ohlc_majority({"a": qfq, "b": qfq, "c": dissent}, {"a": "a", "b": "b", "c": "c"})
    assert winner == (qfq, ["a", "b"], {"a", "b"})
    # Raw validation retains its positive-price contract around the shared voter.
    raw = checked([batch("a", ohlc=qfq), batch("b", ohlc=qfq), batch("c", ohlc=dissent)])
    assert not raw.verified and "insufficient_sources" in kinds(raw)


def test_shared_price_voter_rejects_one_family_despite_matching_aliases():
    prices = tuple(map(Decimal, ("10", "12", "9", "11")))
    assert ohlc_majority({"a": prices, "alias": prices}, {"a": "same", "alias": "same"}) is None
    assert ohlc_majority({}, {}) is None


def test_missing_day_is_an_abstention_not_an_opposing_vote():
    result = checked([batch("a"), batch("b"), batch("c", missing=True), batch("d", missing=True)])
    assert len(result.verified) == 1
    assert proof(result)["missing_sources"] == ["c", "d"]
    assert proof(result)["valid_sources"] == ["a", "b"]


@pytest.mark.parametrize("reason", ["identity", "basis", "provenance", "ohlc", "activity", "duplicate_day"])
def test_invalid_single_source_is_a_warning_and_cannot_poison_good_quorum(reason):
    excluded = batch("c", price=12)
    if reason == "identity":
        excluded.symbol = "sh.600002"
    elif reason == "basis":
        excluded.metadata["adjustment"] = "qfq"
    elif reason == "provenance":
        excluded.raw_ids = []
    elif reason == "ohlc":
        excluded.bars = [replace(excluded.bars[0], high=Decimal(1))]
    elif reason == "activity":
        excluded.bars = [replace(excluded.bars[0], volume=Decimal(-1))]
    else:
        excluded.bars *= 2
    result = checked([batch("a"), batch("b"), excluded])
    assert len(result.verified) == 1
    assert kinds(result) == []
    assert "source_excluded" in kinds(result, "warning")
    assert "c" in proof(result)["invalid_sources"]
    assert proof(result)["sources"] == ["a", "b", "c"]


def test_duplicate_source_batches_do_not_vote_twice():
    result = checked([batch("a"), batch("a"), batch("b")])
    assert not result.verified
    assert "insufficient_sources" in kinds(result)
    assert proof(result)["invalid_sources"]["a"] == "duplicate_or_invalid_source"


def test_one_qualified_price_source_is_insufficient():
    result = checked([batch("a"), batch("b", missing=True)])
    assert not result.verified
    assert kinds(result) == ["insufficient_sources"]


def test_numeric_vote_includes_ohlc_dissenters_as_supporters():
    result = checked([batch("a", volume=100), batch("b", volume=200), batch("c", price=12, volume=200)])
    assert len(result.verified) == 1
    assert result.verified[0].volume == Decimal(200)
    assert proof(result)["witness_sources"] == ["a", "b"]
    assert proof(result)["volume"]["supporting_sources"] == ["b", "c"]
    assert proof(result)["volume"]["dissenting_sources"] == ["a"]
    assert "numeric_dissent_resolved" in kinds(result, "warning")


def test_numeric_vote_cannot_ignore_opposition_from_ohlc_dissenters():
    result = checked([batch("a", volume=100), batch("b", volume=100),
                      batch("c", volume=200), batch("d", price=12, volume=200)])
    assert not result.verified
    assert result.checked_dates == []
    assert proof(result)["ohlc"] == "strict_majority"
    assert proof(result)["volume"]["voting_sources"] == ["a", "b", "c", "d"]
    assert "numeric_conflict" in kinds(result)


def test_numeric_fields_need_independent_family_support_too():
    result = checked([batch("a", family="shared", volume=100),
                      batch("b", family="shared", volume=100), batch("c", volume=200), batch("d", volume=300)])
    assert not result.verified
    assert "numeric_conflict" in kinds(result)


def test_missing_activity_fields_remain_null_without_becoming_zero_votes():
    result = checked([batch("a", volume=None, amount=None),
                      batch("b", volume=100, amount=20), batch("c", volume=100, amount=None)])
    assert len(result.verified) == 1
    assert result.verified[0].volume == Decimal(100)
    assert result.verified[0].amount is None
    assert proof(result)["volume"]["supporting_sources"] == ["b", "c"]
    assert proof(result)["amount"]["status"] == "not_cross_verified"
    assert proof(result)["amount"]["supporting_sources"] == []


def test_numeric_precision_uses_an_actual_finer_observation():
    result = checked([batch("a", volume="1000.4", volume_resolution="1"),
                      batch("b", volume=1000, volume_resolution="100")])
    assert len(result.verified) == 1
    assert result.verified[0].volume == Decimal("1000.4")
    assert proof(result)["volume"]["status"] == "precision_consistent"
    assert proof(result)["volume"]["selected_source"] == "a"
    assert proof(result)["volume"]["value"] == "1000.4"


def test_coarse_precision_cannot_bridge_contradictory_fine_values():
    result = checked([batch("a", volume=1000, volume_resolution="1"),
                      batch("b", volume=1000, volume_resolution="100"),
                      batch("c", volume=1050, volume_resolution="1")])
    assert not result.verified
    assert "numeric_conflict" in kinds(result)
    assert proof(result)["volume"]["reason"] == "ambiguous_precision_groups"


def test_amount_conflict_blocks_publication_even_when_prices_and_volume_agree():
    result = checked([batch("a", amount=100), batch("b", amount=200), batch("c", amount=300)])
    assert not result.verified
    assert proof(result)["volume"]["status"] == "exact_match"
    assert proof(result)["amount"]["status"] == "conflict"


def test_unresolved_date_does_not_block_another_date_with_a_valid_majority():
    tomorrow = date(2026, 6, 2)
    inputs = [batch(source, price=price) for source, price in zip("abc", (10, 12, 14))]
    for item in inputs:
        item.bars.append(replace(batch(item.source).bars[0], date=tomorrow))
    result = verify_many(SECURITY, inputs, [DAY, tomorrow], DAY, tomorrow)
    assert [bar.date for bar in result.verified] == [tomorrow]
    assert result.checked_dates == [tomorrow]
    assert all(issue.date == DAY for issue in result.issues if issue.severity == "error")


def test_unknown_precision_only_supports_exact_values_and_never_an_invented_tolerance():
    result = checked([batch("a", volume="1000.4", volume_resolution=None),
                      batch("b", volume=1000, volume_resolution=None)])
    assert not result.verified
    assert "numeric_conflict" in kinds(result)
    equal = checked([batch("a", volume=1000, volume_resolution=None),
                     batch("b", volume=1000, volume_resolution=None)])
    assert len(equal.verified) == 1


def test_explicit_suspension_with_missing_peers_checks_day_without_manufacturing_price():
    result = checked([batch("baostock", trading=False, volume=0, amount=0, ohlc=(0, 0, 0, 0)),
                      batch("tencent", missing=True), batch("sina", missing=True)])
    assert result.verified == []
    assert result.checked_dates == [DAY]
    assert kinds(result) == []
    assert proof(result)["status_sources"] == ["baostock"]
    assert proof(result)["suspension_rule"] == "explicit_status_without_trading_counterevidence"
    assert proof(result)["witness_sources"] == []


def test_suspension_from_only_one_successful_batch_does_not_complete_window():
    result = checked([batch("baostock", trading=False, volume=0, amount=0, ohlc=(0, 0, 0, 0))])
    assert result.verified == []
    assert result.checked_dates == [DAY]
    assert kinds(result) == ["insufficient_sources"]
    assert next(issue for issue in result.issues if issue.severity == "error").detail["scope"] == "window"


@pytest.mark.parametrize("inputs", [[], [batch("a", missing=True)],
    [batch("a", missing=True, family="shared"), batch("b", missing=True, family="shared")]])
def test_empty_expected_window_still_requires_two_successful_independent_batches(inputs):
    future_listing = replace(SECURITY, listed_date=date(2026, 6, 2))
    result = verify_many(future_listing, inputs, [DAY], DAY, DAY)
    assert result.expected_dates == []
    assert result.verified == []
    assert kinds(result) == ["insufficient_sources"]


def test_empty_expected_window_with_two_successful_batches_can_complete():
    future_listing = replace(SECURITY, listed_date=date(2026, 6, 2))
    result = verify_many(future_listing, [batch("a", missing=True), batch("b", missing=True)], [DAY], DAY, DAY)
    assert result.expected_dates == []
    assert kinds(result) == []


def test_suspension_cannot_override_any_valid_trading_counterevidence():
    result = checked([batch("a", trading=False, volume=0, amount=0), batch("b"),
                      batch("c", trading=False, volume=0, amount=0)])
    assert not result.verified
    assert not result.checked_dates
    assert "trade_status_conflict" in kinds(result)


def test_absence_and_zero_activity_are_not_implicit_suspension_proof():
    missing = checked([batch("a", missing=True), batch("b", missing=True)])
    assert not missing.checked_dates
    zero = checked([batch("a", trading=None, volume=0, amount=0),
                    batch("b", trading=None, volume=0, amount=0)])
    assert not zero.checked_dates
    assert "zero_activity_without_suspension_evidence" in kinds(zero)


def test_decision_and_selected_values_do_not_depend_on_source_iteration_order():
    inputs = [batch("a", volume="1000.4", volume_resolution="1"),
              batch("b", volume=1000, volume_resolution="100"), batch("c", price=12, volume=1000)]
    expected = checked(inputs)
    assert expected.verified
    for order in permutations(inputs):
        actual = checked(list(order))
        assert actual.verified == expected.verified
        assert actual.field_checks == expected.field_checks


def test_legacy_pair_api_keeps_its_unknown_precision_null_behavior():
    left = batch("a", volume="1000.4", volume_resolution=None)
    right = batch("b", volume=1000, volume_resolution=None)
    result = verify(SECURITY, left, right, [DAY], DAY, DAY)
    assert len(result.verified) == 1
    assert result.verified[0].volume is None
    assert "optional_precision_unknown" in kinds(result, "warning")


def with_amount_tolerance(batches, tolerance="1000000"):
    return verify_many(SECURITY, batches, [DAY], DAY, DAY, amount_tolerance_cny=Decimal(tolerance))


@pytest.mark.parametrize("difference,accepted", [
    ("999999.99", True), ("1000000", True), ("1000000.01", False),
])
def test_many_amount_tolerance_exact_boundary(difference, accepted):
    inputs = [batch("a", amount=2000000, amount_resolution="0.0001"),
              batch("b", amount=Decimal("2000000") + Decimal(difference), amount_resolution="100")]
    result = with_amount_tolerance(inputs)
    assert bool(result.verified) is accepted
    decision = proof(result)["amount"]
    assert Decimal(decision["difference"]) == Decimal(difference)
    assert decision["tolerance_cny"] == "1000000"
    if accepted:
        assert result.verified[0].amount == Decimal("2000000")
        assert decision["selected_source"] == "a"
        assert decision["status"] == "tolerance_consistent"


def test_amount_tolerance_majority_selects_real_finer_observation_and_records_dissent():
    inputs = [batch("a", amount=2000000, amount_resolution="100"),
              batch("b", amount=2500000, amount_resolution="0.0001"),
              batch("c", amount=5000000)]
    expected = with_amount_tolerance(inputs)
    assert expected.verified[0].amount == Decimal("2500000")
    assert proof(expected)["amount"]["supporting_sources"] == ["a", "b"]
    assert proof(expected)["amount"]["dissenting_sources"] == ["c"]
    assert proof(expected)["amount"]["source_values"] == {"a": "2000000", "b": "2500000", "c": "5000000"}
    assert "numeric_dissent_resolved" in kinds(expected, "warning")
    for order in permutations(inputs):
        actual = with_amount_tolerance(list(order))
        assert actual.verified == expected.verified
        assert actual.field_checks == expected.field_checks


def test_amount_tolerance_cannot_bridge_overlapping_competing_majorities():
    inputs = [batch("a", amount=0), batch("b", amount=900000), batch("c", amount=1800000)]
    for order in permutations(inputs):
        result = with_amount_tolerance(list(order))
        assert not result.verified
        assert proof(result)["amount"]["reason"] == "ambiguous_tolerance_groups"
        assert proof(result)["amount"]["difference"] == "1800000"


def test_amount_tolerance_four_source_tie_cannot_publish():
    result = with_amount_tolerance([batch("a", amount=0), batch("b", amount=500000),
                                    batch("c", amount=3000000), batch("d", amount=3500000)])
    assert not result.verified
    assert proof(result)["amount"]["reason"] == "no_strict_majority"


def test_amount_tolerance_does_not_give_aliases_extra_votes_or_choose_convenient_member():
    inputs = [batch("a", amount=0, family="shared"), batch("b", amount=1800000, family="shared"),
              batch("c", amount=900000)]
    result = with_amount_tolerance(inputs)
    assert not result.verified
    assert proof(result)["amount"]["reason"] == "no_strict_majority"
    aliases = with_amount_tolerance([batch("a", amount=0, family="shared"),
                                    batch("b", amount=900000, family="shared")])
    assert not aliases.verified
    assert "insufficient_sources" in kinds(aliases)


def test_amount_tolerance_missing_values_abstain_and_unknown_precision_uses_actual_observation():
    lone = with_amount_tolerance([batch("a", amount=0), batch("b", amount=None)])
    assert lone.verified[0].amount is None
    assert proof(lone)["amount"]["source_values"] == {"a": "0"}
    result = with_amount_tolerance([batch("a", amount=0, amount_resolution=None),
                                    batch("b", amount=500000, amount_resolution=None), batch("c", amount=None)])
    assert result.verified[0].amount == Decimal(0)
    assert proof(result)["amount"]["supporting_sources"] == ["a", "b"]
    assert proof(result)["amount"]["missing_sources"] == ["c"]


def test_amount_tolerance_leaves_price_volume_and_zero_policy_unchanged():
    price = with_amount_tolerance([batch("a", amount=0), batch("b", price=12, amount=500000)])
    assert not price.verified and "price_conflict" in kinds(price)
    volume = with_amount_tolerance([batch("a", volume=100, amount=0), batch("b", volume=200, amount=500000)])
    assert not volume.verified and proof(volume)["volume"]["status"] == "conflict"
    inputs = [batch("a", amount=0), batch("b", amount=500000)]
    assert checked(inputs) == with_amount_tolerance(inputs, "0")
    assert not checked(inputs).verified


@pytest.mark.parametrize("invalid", ["NaN", "sNaN", "Infinity", "-Infinity", "-1"])
def test_many_rejects_invalid_amount_tolerance_even_for_empty_window(invalid):
    with pytest.raises(ValueError, match="amount_tolerance_cny"):
        with_amount_tolerance([], invalid)
