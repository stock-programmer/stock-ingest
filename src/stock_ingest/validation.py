from __future__ import annotations

from dataclasses import replace
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation

from .models import Bar, Batch, CheckResult, Issue, Security


PRICE_FIELDS = ("open", "high", "low", "close")


def validate_amount_tolerance_cny(value: Decimal) -> Decimal:
    """Require an explicit, finite nonnegative yuan limit; zero keeps precision rules."""
    if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
        raise ValueError("amount_tolerance_cny must be a finite nonnegative Decimal")
    return value


def _invalid_bar(bar: Bar) -> str | None:
    for field in PRICE_FIELDS:
        value = getattr(bar, field)
        if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
            return f"invalid {field}"
    if not bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high:
        return "OHLC ordering is invalid"
    for field in ("volume", "amount"):
        value = getattr(bar, field)
        if value is not None and (not value.is_finite() or value < 0):
            return f"invalid {field}"
    return None


def verify(security: Security, primary: Batch | None, secondary: Batch | None,
           trading_dates: list[date], start: date, end: date, *,
           amount_tolerance_cny: Decimal = Decimal("0")) -> CheckResult:
    """Check every expected session; only same-basis, cross-source OHLC may publish."""
    amount_tolerance_cny = validate_amount_tolerance_cny(amount_tolerance_cny)
    symbol = security.symbol
    result = CheckResult(expected_dates=sorted({d for d in trading_dates if start <= d <= end
        and (security.listed_date is None or d >= security.listed_date)
        and (security.delisted_date is None or d < security.delisted_date)}))

    def issue(kind, detail, day=None, severity="error"):
        result.issues.append(Issue(symbol, kind, detail, day, severity))

    if primary is None or secondary is None:
        issue("source_unavailable", {"primary": primary is not None, "secondary": secondary is not None})
        return result
    if primary.source == secondary.source:
        issue("same_source", {"source": primary.source})
        return result
    primary_family = primary.metadata.get("source_family", primary.source)
    if primary_family == secondary.metadata.get("source_family", secondary.source):
        issue("same_source", {"source_family": primary_family,
                              "sources": [primary.source, secondary.source]})
        return result
    for batch in (primary, secondary):
        if batch.symbol != symbol:
            issue("identity_mismatch", {"source": batch.source, "returned": batch.symbol})
            return result
        if batch.metadata.get("adjustment") != "unadjusted":
            issue("unknown_price_basis", {"source": batch.source, "basis": batch.metadata.get("adjustment")})
            return result
        if not batch.raw_ids:
            issue("missing_provenance", {"source": batch.source})
            return result

    expected = set(result.expected_dates)
    index: list[dict[date, Bar]] = []
    blocked_dates: set[date] = set()
    for batch in (primary, secondary):
        by_date = {}
        for bar in batch.bars:
            if bar.date in by_date:
                blocked_dates.add(bar.date)
                issue("duplicate_date", {"source": batch.source}, bar.date)
            by_date[bar.date] = bar
            if not start <= bar.date <= end:
                issue("outside_requested_window", {"source": batch.source}, bar.date)
                blocked_dates.add(bar.date)
            elif bar.date not in expected:
                issue("unexpected_session", {"source": batch.source}, bar.date)
                blocked_dates.add(bar.date)
        index.append(by_date)

    for day in result.expected_dates:
        if day in blocked_dates:
            continue
        left, right = index[0].get(day), index[1].get(day)
        invalid_activity = any(value is not None and (not value.is_finite() or value < 0)
                               for bar in (left, right) if bar is not None
                               for value in (bar.volume, bar.amount))
        if invalid_activity:
            issue("invalid_activity", {}, day)
            continue
        # Explicit trade-status evidence is required; absence or zero volume alone is insufficient.
        suspended = [b for b in (left, right) if b is not None and b.is_trading is False]
        if suspended:
            other_trades = any(b is not None and (b.is_trading is True or (b.volume is not None and b.volume > 0)
                              or (b.amount is not None and b.amount > 0))
                               for b in (left, right))
            if other_trades:
                issue("trade_status_conflict", {}, day)
            else:
                issue("confirmed_suspension", {"sources": [batch.source for batch, bar in
                      zip((primary, secondary), (left, right)) if bar is not None and bar.is_trading is False]}, day, "info")
                result.checked_dates.append(day)
            continue
        if left is None or right is None:
            issue("missing_session", {"primary_present": left is not None, "secondary_present": right is not None}, day)
            continue
        invalid = [(b.source, _invalid_bar(row)) for b, row in ((primary, left), (secondary, right))]
        if any(error for _, error in invalid):
            issue("invalid_bar", {source: error for source, error in invalid if error}, day)
            continue
        if all(b.volume == 0 and (b.amount is None or b.amount == 0) for b in (left, right)):
            issue("zero_activity_without_suspension_evidence", {}, day)
            continue
        differences = {field: {primary.source: str(getattr(left, field)), secondary.source: str(getattr(right, field))}
                       for field in PRICE_FIELDS if getattr(left, field) != getattr(right, field)}
        if differences:
            issue("price_conflict", differences, day)
            continue
        proof = {"price_basis": "unadjusted", "ohlc": "exact_match",
                 "sources": [primary.source, secondary.source]}
        if amount_tolerance_cny > 0:
            proof["amount_tolerance_cny"] = str(amount_tolerance_cny)
        optional_values = {}
        material_conflict = False
        for field in ("volume", "amount"):
            a, b = getattr(left, field), getattr(right, field)
            if field == "amount" and amount_tolerance_cny > 0:
                batches = {batch.source: batch for batch in (primary, secondary)}
                bars = {primary.source: left, secondary.source: right}
                families = {source: batch.metadata.get("source_family", source)
                            for source, batch in batches.items()}
                value, field_proof, conflict = _numeric_consensus(
                    field, batches, bars, families, amount_tolerance_cny=amount_tolerance_cny)
                optional_values[field], proof[field] = value, field_proof
                if conflict:
                    issue("numeric_conflict", {"field": field, **field_proof}, day)
                    material_conflict = True
                continue
            if a is None or b is None:
                optional_values[field] = None
                proof[field] = "not_cross_verified"
                continue
            if a == b:
                optional_values[field] = a
                proof[field] = "exact_match"
                continue
            try:
                ra = Decimal(str(primary.metadata[field + "_resolution"]))
                rb = Decimal(str(secondary.metadata[field + "_resolution"]))
                if not ra.is_finite() or not rb.is_finite() or ra <= 0 or rb <= 0:
                    raise ValueError("invalid resolution")
            except (KeyError, ValueError, InvalidOperation):
                optional_values[field] = None
                proof[field] = "unknown_precision"
                issue("optional_precision_unknown", {"field": field, "values": [str(a), str(b)]}, day, "warning")
                continue
            # A source rounding to a coarser unit represents an interval, not exact shares/yuan.
            tolerance = max(ra, rb) / 2
            if abs(a - b) <= tolerance:
                optional_values[field] = a if ra <= rb else b
                proof[field] = {"status": "precision_consistent", "resolution": str(min(ra, rb)),
                                "difference": str(abs(a-b)), "tolerance": str(tolerance)}
            else:
                issue("numeric_conflict", {"field": field, "values": [str(a), str(b)],
                                          "tolerance": str(tolerance)}, day)
                material_conflict = True
        if material_conflict:
            continue
        result.verified.append(replace(left, **optional_values))
        result.checked_dates.append(day)
        result.field_checks[day.isoformat()] = proof
    return result


MULTISOURCE_RULE_VERSION = "multi_source_v1"


def _declared_resolution(batch: Batch, field: str) -> Decimal | None:
    try:
        resolution = Decimal(str(batch.metadata.get(field + "_resolution")))
        return resolution if resolution.is_finite() and resolution > 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _supporting_families(values: dict, families: dict[str, str], agrees) -> tuple[list[str], set[str]]:
    """An upstream family has one vote, and all its observations must support it."""
    members: dict[str, list[str]] = {}
    for source in values:
        members.setdefault(families[source], []).append(source)
    supporting = {family for family, sources in members.items()
                  if all(agrees(source, values[source]) for source in sources)}
    return sorted(source for source in values if families[source] in supporting), supporting


def ohlc_majority(values: dict[str, tuple[Decimal, ...]], families: dict[str, str]
                  ) -> tuple[tuple[Decimal, ...], list[str], set[str]] | None:
    """Select an observed OHLC tuple with at least two independent-family votes.

    Callers validate identity, price basis, provenance and prices before voting.
    A family votes only when all of its supplied observations agree; its vote
    must join a strict majority of the families with an eligible observation.
    """
    family_count = len({families[source] for source in values})
    winners = []
    for candidate in set(values.values()):
        support, supporting = _supporting_families(
            values, families, lambda _source, actual: actual == candidate)
        if len(supporting) >= 2 and 2 * len(supporting) > family_count:
            winners.append((candidate, support, supporting))
    return winners[0] if len(winners) == 1 else None


def _numeric_consensus(field: str, batches: dict[str, Batch], bars: dict[str, Bar],
                       families: dict[str, str], *,
                       amount_tolerance_cny: Decimal = Decimal("0")) -> tuple[Decimal | None, dict, bool]:
    amount_tolerance_cny = validate_amount_tolerance_cny(amount_tolerance_cny)
    values = {source: getattr(bar, field) for source, bar in bars.items()
              if getattr(bar, field) is not None}
    voters = sorted(values)
    family_count = len({families[source] for source in voters})
    proof = {"status": "not_cross_verified", "value": None, "voting_sources": voters,
             "supporting_sources": [], "dissenting_sources": [], "invalid_sources": {},
             "missing_sources": sorted(set(bars) - set(values)),
             "voting_family_count": family_count}
    use_amount_tolerance = field == "amount" and amount_tolerance_cny > 0
    if use_amount_tolerance:
        proof.update(tolerance_cny=str(amount_tolerance_cny),
                     source_values={source: str(values[source]) for source in voters})
    if not values:
        return None, proof, False
    if family_count < 2 and len(set(values.values())) == 1:
        # A single independent observation cannot certify an optional value.
        return None, proof, False
    resolutions = {source: _declared_resolution(batches[source], field) for source in voters}
    if use_amount_tolerance:
        return _amount_tolerance_consensus(values, families, resolutions, proof, amount_tolerance_cny)

    def agrees(source, actual, candidate):
        if actual == candidate:
            return True
        resolution = resolutions[source]
        return resolution is not None and abs(actual - candidate) <= resolution / 2

    candidates = []
    for candidate in set(values.values()):
        sources, supporting = _supporting_families(
            values, families, lambda source, actual: agrees(source, actual, candidate))
        anchors = [source for source in sources if values[source] == candidate]
        if len(supporting) < 2 or 2 * len(supporting) <= family_count or not anchors:
            continue
        candidates.append((candidate, sources, frozenset(supporting), anchors))
    # Interval compatibility is not transitive. Two incompatible fine values
    # sharing a coarse supporter form two groups, not one consensus component.
    maximal = [candidate for candidate in candidates
               if not any(candidate[2] < other[2] for other in candidates)]
    groups = {candidate[2] for candidate in maximal}
    if len(groups) != 1:
        proof.update(status="conflict", dissenting_sources=voters,
                     reason="ambiguous_precision_groups" if len(groups) > 1 else "no_strict_majority")
        return None, proof, True
    choices = [(resolutions[source] or Decimal("Infinity"), source, candidate)
               for candidate in maximal for source in candidate[3]]
    _, selected_source, selected = min(choices, key=lambda choice: choice[:2])
    value, sources, supporting, _ = selected
    proof.update(
        status="exact_match" if all(values[source] == value for source in sources) else "precision_consistent",
        value=str(value), supporting_sources=sources,
        dissenting_sources=sorted(set(voters) - set(sources)),
        supporting_family_count=len(supporting), selected_source=selected_source,
        resolutions={source: str(resolutions[source]) if resolutions[source] is not None else None
                     for source in voters},
    )
    return value, proof, False


def _amount_tolerance_consensus(values: dict[str, Decimal], families: dict[str, str],
                               resolutions: dict[str, Decimal | None], proof: dict,
                               tolerance: Decimal) -> tuple[Decimal | None, dict, bool]:
    """Find one majority whose entire value span fits the explicit yuan limit."""
    groups = set()
    for lower in set(values.values()):
        _, supporting = _supporting_families(
            values, families, lambda _source, value: lower <= value <= lower + tolerance)
        if len(supporting) >= 2 and 2 * len(supporting) > proof["voting_family_count"]:
            groups.add(frozenset(supporting))
    maximal = [group for group in groups if not any(group < other for other in groups)]
    if len(maximal) != 1:
        proof.update(status="conflict", dissenting_sources=sorted(values),
                     difference=str(max(values.values()) - min(values.values())),
                     reason="ambiguous_tolerance_groups" if maximal else "no_strict_majority")
        return None, proof, True
    supporting = maximal[0]
    sources = sorted(source for source in values if families[source] in supporting)
    selected_source = min(sources, key=lambda source: (resolutions[source] or Decimal("Infinity"), source))
    value = values[selected_source]
    difference = max(values[source] for source in sources) - min(values[source] for source in sources)
    proof.update(status="exact_match" if difference == 0 else "tolerance_consistent",
                 value=str(value), selected_source=selected_source, difference=str(difference),
                 supporting_sources=sources, supporting_family_count=len(supporting),
                 dissenting_sources=sorted(set(values) - set(sources)),
                 resolutions={source: str(resolutions[source]) if resolutions[source] is not None else None
                              for source in sorted(values)})
    return value, proof, False


def verify_many(security: Security, batches: list[Batch], trading_dates: list[date],
                start: date, end: date, *, amount_tolerance_cny: Decimal = Decimal("0")) -> CheckResult:
    """Adjudicate complete OHLC observations by independent-family majority.

    Invalid sources are retained as warnings, never votes. Optional activity
    fields vote independently over all eligible same-day observations, including
    OHLC dissenters. Every published number is an actual observed value.
    """
    amount_tolerance_cny = validate_amount_tolerance_cny(amount_tolerance_cny)
    result = CheckResult(expected_dates=sorted({day for day in trading_dates if start <= day <= end
        and (security.listed_date is None or day >= security.listed_date)
        and (security.delisted_date is None or day < security.delisted_date)}))
    expected = set(result.expected_dates)

    def issue(kind, detail, day=None, severity="error"):
        result.issues.append(Issue(security.symbol, kind, detail, day, severity))

    counts = Counter(batch.source for batch in batches)
    sources = sorted(counts)
    eligible: dict[str, Batch] = {}
    families: dict[str, str] = {}
    invalid = {}
    indexed: dict[str, dict[date, Bar]] = {}
    duplicates: dict[str, set[date]] = {}
    for batch in batches:
        source = batch.source
        family = batch.metadata.get("source_family", source)
        reason = None
        if not isinstance(source, str) or not source or counts[source] != 1:
            reason = "duplicate_or_invalid_source"
        elif batch.symbol != security.symbol:
            reason = "identity_mismatch"
        elif batch.metadata.get("adjustment") != "unadjusted":
            reason = "unknown_price_basis"
        elif not batch.raw_ids:
            reason = "missing_provenance"
        elif not isinstance(family, str) or not family:
            reason = "invalid_source_family"
        if reason:
            if source not in invalid:
                issue("source_excluded", {"source": source, "reason": reason}, severity="warning")
            invalid[source] = reason
            continue
        eligible[source], families[source] = batch, family
        by_day, repeated = {}, set()
        for bar in batch.bars:
            if bar.date in by_day:
                repeated.add(bar.date)
            by_day[bar.date] = bar
            if bar.date not in expected:
                issue("source_row_excluded", {"source": source, "reason": "unexpected_session"},
                      bar.date, "warning")
        indexed[source], duplicates[source] = by_day, repeated

    for day in result.expected_dates:
        day_invalid = dict(invalid)
        bars: dict[str, Bar] = {}
        missing = []
        for source in eligible:
            bar = indexed[source].get(day)
            if bar is None:
                missing.append(source)
                continue
            reason = "duplicate_date" if day in duplicates[source] else None
            if reason is None:
                if any(value is not None and (not isinstance(value, Decimal)
                       or not value.is_finite() or value < 0) for value in (bar.volume, bar.amount)):
                    reason = "invalid_activity"
                elif bar.is_trading is not False:
                    reason = _invalid_bar(bar)
            if reason:
                day_invalid[source] = reason
                issue("source_excluded", {"source": source, "reason": reason}, day, "warning")
            else:
                bars[source] = bar
        proof = {"rule_version": MULTISOURCE_RULE_VERSION, "price_basis": "unadjusted",
                 "sources": sources, "valid_sources": sorted(bars),
                 "source_families": dict(families), "invalid_sources": day_invalid,
                 "missing_sources": sorted(missing), "supporting_sources": [],
                 "dissenting_sources": [], "witness_sources": [], "ohlc": "unresolved"}
        if amount_tolerance_cny > 0:
            proof["amount_tolerance_cny"] = str(amount_tolerance_cny)
        result.field_checks[day.isoformat()] = proof
        suspended = sorted(source for source, bar in bars.items() if bar.is_trading is False)
        if suspended:
            trading = sorted(source for source, bar in bars.items() if bar.is_trading is True
                or bar.volume is not None and bar.volume > 0 or bar.amount is not None and bar.amount > 0)
            if trading:
                proof.update(status="trade_status_conflict", status_sources=suspended,
                             dissenting_sources=trading)
                issue("trade_status_conflict", {"suspended_sources": suspended, "trading_sources": trading}, day)
            else:
                proof.update(status="confirmed_suspension", ohlc="not_applicable",
                             supporting_sources=suspended, status_sources=suspended,
                             suspension_rule="explicit_status_without_trading_counterevidence")
                issue("confirmed_suspension", {"sources": suspended,
                      "rule": proof["suspension_rule"]}, day, "info")
                result.checked_dates.append(day)
            continue
        tuples = {source: tuple(getattr(bar, field) for field in PRICE_FIELDS) for source, bar in bars.items()}
        family_count = len({families[source] for source in bars})
        proof["voting_family_count"] = family_count
        winner = ohlc_majority(tuples, families)
        if winner is None:
            issue("insufficient_sources" if family_count < 2 else "price_conflict",
                  {"sources": sorted(bars), "source_families": dict(families),
                   "values": {source: dict(zip(PRICE_FIELDS, map(str, values)))
                              for source, values in tuples.items()}}, day)
            continue
        if all(bar.volume == 0 and (bar.amount is None or bar.amount == 0) for bar in bars.values()):
            issue("zero_activity_without_suspension_evidence", {}, day)
            continue
        values, support, supporting = winner
        witnesses, seen = [], set()
        for source in support:
            if families[source] not in seen:
                witnesses.append(source)
                seen.add(families[source])
        dissenters = sorted(set(bars) - set(support))
        proof.update(ohlc="strict_majority", supporting_sources=support,
                     supporting_family_count=len(supporting), dissenting_sources=dissenters,
                     witness_sources=witnesses[:2])
        if dissenters:
            issue("price_dissent_resolved", {"supporting_sources": support, "dissenting_sources": dissenters},
                  day, "warning")
        activity, blocked = {}, False
        for field in ("volume", "amount"):
            value, field_proof, conflict = _numeric_consensus(
                field, eligible, bars, families, amount_tolerance_cny=amount_tolerance_cny)
            activity[field], proof[field] = value, field_proof
            if conflict:
                blocked = True
                issue("numeric_conflict", {"field": field, **field_proof}, day)
            elif field_proof["dissenting_sources"]:
                issue("numeric_dissent_resolved", {"field": field, **field_proof}, day, "warning")
        if blocked:
            continue
        result.verified.append(replace(bars[witnesses[0]], **activity))
        result.checked_dates.append(day)
        proof["status"] = "verified"
    if len(set(families.values())) < 2 and not any(issue.severity == "error" for issue in result.issues):
        # An empty listing window or a suspension-only window still needs two
        # independently obtained batches before its checkpoint is complete.
        # A peer may legitimately omit a suspended day, but a failed fetch is
        # not the same evidence as a successfully obtained empty batch.
        issue("insufficient_sources", {"scope": "window", "sources": sorted(eligible),
              "source_families": dict(families)})
    return result
