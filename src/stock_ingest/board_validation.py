"""Compare channels of the same publisher index without manufacturing prices.

An adapter/wrapper is not an independent supplier. Callers must retain the
actual upstream ``source_family`` and explicitly declare ``independent=True``
only for a separately established supplier. Official publisher endpoints and
their AKShare/Tushare wrappers normally belong to the publisher's one family.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

RULE_VERSION = "sector_close_v1"
STATUSES = {"single_source", "publisher_consistent", "cross_source_verified", "conflict"}
FIELDS = ("open", "high", "low", "close", "volume", "amount")


def _identity(value):
    result = tuple(value.get(key) for key in ("source", "board_type", "code"))
    if any(not isinstance(item, str) or not item.strip() for item in result):
        raise ValueError("Sector identity requires source, board_type and code")
    return result


def _price(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (ValueError, TypeError, InvalidOperation):
        return None
    return parsed if parsed.is_finite() and parsed > 0 else None


def _evidence(value):
    return isinstance(value, list) and bool(value) and all(isinstance(x, str) and x.strip() for x in value)


def _primary_fields(bar):
    """A close-only record must not invent the other three price fields."""
    fields = ("open", "high", "low")
    supplied = [bar.get(field) is not None for field in fields]
    if any(supplied) and not all(supplied):
        raise ValueError("Primary sector OHLC must be complete or absent")
    if _price(bar.get("close")) is None:
        raise ValueError("Primary sector close must be a finite positive price")
    if all(supplied):
        prices = [_price(bar.get(field)) for field in (*fields, "close")]
        if any(price is None for price in prices):
            raise ValueError("Primary sector OHLC must contain finite positive prices")
        opening, high, low, close = prices
        if low > min(opening, close) or high < max(opening, close):
            raise ValueError("Invalid primary sector OHLC ordering")
        return ["open", "high", "low", "close"]
    return ["close"]


def _same_primary_price(actual, expected):
    # Missing is different from invalid: a forged NaN must not compare equal
    # to the deliberately absent field of a genuine close-only observation.
    return actual is None if expected is None else _price(actual) == _price(expected)


def _observation(board, channel, family, independent, row, *, primary=False, reason=None):
    raw_ids = row.get("raw_ids")
    if isinstance(raw_ids, (list, tuple)):
        raw_ids = list(raw_ids)
    return {"channel": channel, "source_family": family, "independent": independent is True,
            "primary": primary, **{key: board.get(key) for key in ("source", "board_type", "code")},
            "trade_date": str(row.get("trade_date")),
            "values": {key: str(row[key]) if row.get(key) is not None else None for key in FIELDS if key in row},
            "raw_ids": raw_ids if raw_ids is not None else [], "reason": reason}


def quality_from_observations(board, bar, observations):
    """Recompute the persisted decision, including the primary price/evidence.

    Storage calls this again, so a caller cannot promote a row by supplying a
    verified status unsupported by its channel observations.
    """
    identity = _identity(board)
    price_fields = _primary_fields(bar)
    day, close = str(bar["trade_date"]), _price(bar.get("close"))
    if close is None or not isinstance(observations, list) or not observations:
        raise ValueError("Sector quality requires a positive primary close and observations")
    primary = [item for item in observations if item.get("primary") is True]
    if len(primary) != 1:
        raise ValueError("Sector quality requires exactly one primary observation")
    first = primary[0]
    if (_identity(first) != identity or first.get("trade_date") != day or first.get("reason")
            or not _evidence(first.get("raw_ids")) or set(first["raw_ids"]) != set(bar.get("raw_ids", []))
            or any(not _same_primary_price(first.get("values", {}).get(key), bar.get(key))
                   for key in ("open", "high", "low", "close"))):
        raise ValueError("Primary observation does not describe the published sector bar")
    channels = Counter(item.get("channel") for item in observations)
    if channels[first.get("channel")] != 1:
        raise ValueError("Primary channel must not be reused by another observation")
    matching, conflicts, missing, invalid, ohlc_conflicts = [], [], [], {}, {}
    family = first.get("source_family")
    if not isinstance(family, str) or not family.strip():
        raise ValueError("Primary observation requires an upstream source family")
    independent_families = {family}
    for item in observations:
        channel = item.get("channel")
        if not isinstance(channel, str) or not channel.strip():
            raise ValueError("Observation requires a channel identifier")
        reason = item.get("reason")
        if channels[channel] != 1:
            reason = "duplicate_channel"
        elif tuple(item.get(k) for k in ("source", "board_type", "code")) != identity:
            reason = "identity_mismatch"
        elif item.get("trade_date") != day:
            reason = "date_mismatch"
        elif not reason and not _evidence(item.get("raw_ids")):
            reason = "missing_evidence"
        elif not reason and _price(item.get("values", {}).get("close")) is None:
            reason = "invalid_close"
        if reason:
            if reason == "missing_date":
                missing.append(channel)
            else:
                invalid[channel] = reason
            continue
        if _price(item["values"]["close"]) != close:
            conflicts.append(channel)
        else:
            matching.append(channel)
            peer_family = item.get("source_family")
            if item.get("independent") is True and isinstance(peer_family, str) and peer_family.strip():
                independent_families.add(peer_family)
        differences = [field for field in ("open", "high", "low")
                       if field in price_fields and item["values"].get(field) is not None
                       and _price(item["values"][field]) != _price(bar.get(field))]
        if differences:
            ohlc_conflicts[channel] = differences
    status = ("conflict" if conflicts else "cross_source_verified" if len(independent_families) > 1
              else "publisher_consistent" if len(matching) > 1 else "single_source")
    return {"rule_version": RULE_VERSION, "status": status, "close_status": status,
            "price_fields": price_fields, "close_only": price_fields == ["close"],
            "primary_channel": first["channel"], "primary_family": family,
            "matching_channels": sorted(matching), "conflicting_channels": sorted(conflicts),
            "missing_channels": sorted(missing), "invalid_channels": invalid,
            "independent_family_count": len(independent_families),
            "ohlc_conflicts": ohlc_conflicts}


def verify_sector_bars(board, primary_rows, observations=(), *, primary_channel="primary", primary_family=None):
    """Return original primary rows enriched with quality and per-day evidence.

    ``observations`` contains batches shaped like::

        {"channel": "shenwan_analysis", "source": "shenwan",
         "board_type": "industry_l2", "code": "801737",
         "source_family": "shenwan", "independent": False,
         "rows": [{"trade_date": date(...), "close": Decimal(...), "raw_ids": [...]}]}

    A failed batch may set ``error`` to a safe error category. Missing dates,
    malformed rows, duplicate channels/dates and other index identities never
    count as agreement. Close disagreement is retained as a conflict even if
    several other channels agree. OHLC disagreements do not change close status.
    """
    _identity(board)
    primary_family = primary_family or board["source"]
    batches, output, seen = list(observations), [], set()
    for row in primary_rows:
        day = row.get("trade_date")
        if not isinstance(day, date) or isinstance(day, datetime) or day in seen:
            raise ValueError("Primary sector dates must be unique date values")
        seen.add(day)
        items = [_observation(board, primary_channel, primary_family, False, row, primary=True)]
        for batch in batches:
            channel = batch.get("channel")
            family = batch.get("source_family") or board["source"]
            matches = [peer for peer in batch.get("rows", []) if str(peer.get("trade_date")) == str(day)]
            reason = "channel_failed" if batch.get("error") else "duplicate_date" if len(matches) > 1 else None
            if not matches:
                matches = [{"trade_date": day}]
                reason = reason or "missing_date"
            for peer in matches:
                items.append(_observation(batch, channel, family, batch.get("independent"), peer, reason=reason))
        enriched = dict(row)
        enriched["observations"] = items
        enriched["quality"] = quality_from_observations(board, enriched, items)
        output.append(enriched)
    return output
