from datetime import date, timedelta
from decimal import Decimal

import pytest

from stock_ingest.board_validation import verify_sector_bars
from stock_ingest.board_storage import BoardDatabase


DAY = date(2026, 10, 9)
BOARD = {"source": "shenwan", "board_type": "industry_l2", "code": "801737"}


def bar(**changes):
    return {"trade_date": DAY, "open": Decimal("99"), "high": Decimal("102"),
            "low": Decimal("98"), "close": Decimal("100"), "volume": None,
            "amount": None, "raw_ids": ["primary-evidence"], **changes}


def batch(channel="analysis", **changes):
    return {**BOARD, "channel": channel, "source_family": "shenwan",
            "rows": [{"trade_date": DAY, "close": Decimal("100"), "raw_ids": [channel + "-evidence"]}],
            **changes}


def checked(*batches):
    return verify_sector_bars(BOARD, [bar()], batches, primary_channel="trend")[0]


def test_unchecked_primary_is_single_source_and_input_is_unchanged():
    original = bar()
    assert verify_sector_bars(BOARD, [original])[0]["quality"]["status"] == "single_source"
    assert "quality" not in original


def test_official_endpoint_and_wrappers_are_one_family_not_independent_votes():
    result = checked(batch(), batch("akshare"), batch("tushare", independent=True))
    assert result["quality"]["status"] == "publisher_consistent"
    assert result["quality"]["independent_family_count"] == 1
    assert len(result["observations"]) == 4


def test_independence_requires_explicit_assertion_and_another_upstream():
    assert checked(batch("vendor", source_family="separate"))["quality"]["status"] == "publisher_consistent"
    result = checked(batch("vendor", source_family="separate", independent=True))
    assert result["quality"]["status"] == "cross_source_verified"
    assert result["quality"]["independent_family_count"] == 2


def test_conflicting_close_wins_over_multiple_matches_without_averaging():
    dissent = batch("dissent", rows=[{"trade_date": DAY, "close": Decimal("100.01"), "raw_ids": ["bad"]}])
    result = checked(batch(), batch("another"), dissent)
    assert result["quality"]["status"] == "conflict"
    assert result["quality"]["conflicting_channels"] == ["dissent"]
    assert result["close"] == Decimal("100")
    assert result["observations"][-1]["values"]["close"] == "100.01"


def test_high_low_conflict_does_not_disqualify_matching_close():
    peer = batch(rows=[{"trade_date": DAY, "close": Decimal("100"), "high": Decimal("103"),
                        "low": Decimal("97"), "raw_ids": ["peer"]}])
    result = checked(peer)
    assert result["quality"]["status"] == "publisher_consistent"
    assert result["quality"]["ohlc_conflicts"] == {"analysis": ["high", "low"]}
    assert result["high"] == Decimal("102")


@pytest.mark.parametrize("change", [{"source": "ths"}, {"board_type": "industry_l1"}, {"code": "801730"}])
def test_same_name_or_code_from_another_identity_cannot_validate(change):
    result = checked(batch(**change))
    assert result["quality"]["status"] == "single_source"
    assert result["quality"]["invalid_channels"] == {"analysis": "identity_mismatch"}


@pytest.mark.parametrize("change,reason", [
    ({"rows": []}, "missing_date"),
    ({"error": "network_failed"}, "channel_failed"),
    ({"rows": [{"trade_date": DAY - timedelta(days=1), "close": 100, "raw_ids": ["old"]}]}, "missing_date"),
    ({"rows": [{"trade_date": DAY, "close": 100, "raw_ids": []}]}, "missing_evidence"),
    ({"rows": [{"trade_date": DAY, "close": 100, "raw_ids": "not-a-list"}]}, "missing_evidence"),
    ({"rows": [{"trade_date": DAY, "close": "NaN", "raw_ids": ["bad"]}]}, "invalid_close"),
    ({"rows": [{"trade_date": DAY, "close": 0, "raw_ids": ["bad"]}]}, "invalid_close"),
])
def test_missing_failed_or_invalid_channel_does_not_count(change, reason):
    result = checked(batch(**change))
    assert result["quality"]["status"] == "single_source"
    quality = result["quality"]
    if reason == "missing_date":
        assert quality["missing_channels"] == ["analysis"]
    else:
        assert quality["invalid_channels"] == {"analysis": reason}


def test_duplicate_channels_dates_cannot_vote_but_evidence_is_retained():
    result = checked(batch(), batch())
    assert result["quality"]["status"] == "single_source"
    assert len(result["observations"]) == 3
    duplicate = batch()
    duplicate["rows"] *= 2
    assert checked(duplicate)["quality"]["status"] == "single_source"
    with pytest.raises(ValueError, match="Primary channel"):
        checked(batch("trend"))


def test_each_date_is_checked_separately_and_missing_peer_is_not_carried():
    result = verify_sector_bars(BOARD, [bar(), bar(trade_date=DAY + timedelta(days=1))], [batch()])
    assert [row["quality"]["status"] for row in result] == ["publisher_consistent", "single_source"]


def test_storage_rejects_forged_quality_or_price_before_connecting():
    db = BoardDatabase("host=invalid.invalid")
    result = checked()
    result["quality"]["status"] = "cross_source_verified"
    with pytest.raises(ValueError, match="quality does not match"):
        db.save_bars(BOARD, [result], DAY, DAY)
    result = checked(batch())
    result["observations"][0]["values"]["close"] = "99"
    with pytest.raises(ValueError, match="Primary observation"):
        db.save_bars(BOARD, [result], DAY, DAY)


def test_storage_writes_all_observations_quality_and_window_in_one_connection(monkeypatch):
    from unittest.mock import MagicMock

    db = BoardDatabase("unused")
    connection = MagicMock()
    context = MagicMock()
    context.__enter__.return_value = connection
    open_connection = MagicMock(return_value=context)
    monkeypatch.setattr(db, "_connection", open_connection)
    row = checked(batch())
    assert db.save_bars(BOARD, [row], DAY, DAY) == 1
    open_connection.assert_called_once()
    calls = connection.cursor.return_value.__enter__.return_value.executemany.call_args_list
    assert "sector_bar_observation" in calls[0].args[0]
    assert len(calls[0].args[1]) == 2
    assert "sector_daily_bar" in calls[1].args[0]
    assert calls[1].args[1][0][-1].obj == row["quality"]


def test_close_only_primary_retains_real_close_without_inventing_ohlc():
    primary = {"trade_date": DAY, "close": Decimal("100"), "raw_ids": ["analysis-evidence"]}
    full_peer = batch("trend", rows=[bar(raw_ids=["trend-evidence"])])
    result = verify_sector_bars(BOARD, [primary], [full_peer], primary_channel="analysis")[0]
    assert result["quality"]["status"] == "publisher_consistent"
    assert result["quality"]["price_fields"] == ["close"]
    assert result["quality"]["close_only"] is True
    assert result["quality"]["ohlc_conflicts"] == {}
    assert all(field not in result for field in ("open", "high", "low"))


@pytest.mark.parametrize("partial", [
    {"open": None}, {"high": None}, {"low": None},
    {"open": None, "high": None}, {"open": None, "low": None}, {"high": None, "low": None},
])
def test_primary_partial_ohlc_is_never_accepted(partial):
    with pytest.raises(ValueError, match="complete or absent"):
        verify_sector_bars(BOARD, [bar(**partial)])


def test_close_only_primary_observation_cannot_smuggle_an_invalid_price_as_missing():
    primary = bar(open=None, high=None, low=None)
    row = verify_sector_bars(BOARD, [primary])[0]
    row["observations"][0]["values"]["high"] = "NaN"
    with pytest.raises(ValueError, match="Primary observation"):
        BoardDatabase("host=invalid.invalid").save_bars(BOARD, [row], DAY, DAY)


@pytest.mark.parametrize("value", [None, Decimal("0"), Decimal("-1"), Decimal("NaN"),
                                  Decimal("Infinity"), Decimal("-Infinity"), 100.0, True])
def test_close_only_invalid_close_is_rejected_before_database_connection(value):
    with pytest.raises(ValueError):
        BoardDatabase("host=invalid.invalid").save_bars(
            BOARD, [bar(open=None, high=None, low=None, close=value)], DAY, DAY)


def test_storage_close_only_uses_sql_nulls_and_labels_field_availability(monkeypatch):
    from unittest.mock import MagicMock

    db = BoardDatabase("unused")
    context = MagicMock()
    monkeypatch.setattr(db, "_connection", lambda: context)
    primary = {"trade_date": DAY, "close": Decimal("100"), "raw_ids": ["close-only-evidence"]}
    db.save_bars(BOARD, [primary], DAY, DAY)
    cursor = context.__enter__.return_value.cursor.return_value.__enter__.return_value
    values = cursor.executemany.call_args_list[1].args[1][0]
    assert values[4:8] == (None, None, None, Decimal("100"))
    assert values[-1].obj["close_only"] is True
    assert values[-1].obj["price_fields"] == ["close"]
