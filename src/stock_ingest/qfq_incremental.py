"""Extend a QFQ snapshot only after a current, complete Sohu history matches.

Sohu's endpoint always returns its daily history.  Comparing every previously
published OHLC value lets other providers request only new dates without
assuming that one unchanged price proves an unchanged adjustment factor.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from pathlib import Path

from psycopg.types.json import Jsonb

from .runtime import _durable_write, qfq_report_summary
from .storage import _plain


_HISTORY_SQL = """
    SELECT trade_date,open,high,low,close,snapshot_id,quality
    FROM daily_bar_qfq WHERE symbol=%s ORDER BY trade_date
"""
_CHECKPOINT_SQL = """
    SELECT symbol,start_date,end_date,status,run_id,snapshot_id,
           published_start,published_end,verified_rows,expected_dates,checked_dates,report_summary
    FROM qfq_checkpoint WHERE symbol = %s
"""


def eligible(row, floor, end, expected) -> bool:
    """Require a complete prior snapshot that is a strict calendar prefix."""
    if not row or row.get("status") != "VERIFIED" or not row.get("snapshot_id"):
        return False
    old_end = row.get("end_date")
    if (not isinstance(old_end, date) or not floor <= old_end < end
            or row.get("start_date") != floor or row.get("published_start") != floor
            or row.get("published_end") != old_end):
        return False
    days = list(expected)
    if days != sorted(set(days)) or any(day < floor or day > end for day in days):
        return False
    prior = [str(day) for day in days if day <= old_end]
    return bool(prior and any(day > old_end for day in days)
                and row.get("expected_dates") == prior
                and row.get("checked_dates") == prior)


def _history(conn, row):
    return conn.execute(_HISTORY_SQL, (row["symbol"],)).fetchall()


def load_history(db, row):
    with db._connection() as conn:
        return _history(conn, row)


def history_matches(row, history, sohu_batch, expected, floor, end, suspended) -> bool:
    """Check every stored date/value and every prior suspension, without sampling."""
    from . import qfq

    if (not eligible(row, floor, end, expected) or sohu_batch.source != "sohu"
            or not qfq._source_contract_valid(sohu_batch, row["symbol"], floor, end)):
        return False
    prior_days = {day for day in expected if day <= row["end_date"]}
    expected_days = set(expected)
    current = {}
    for bar in sohu_batch.bars:
        if (bar.date in current or bar.date not in expected_days
                or not qfq._valid_price(bar)):
            return False
        current[bar.date] = bar
    stored = {}
    for item in history:
        day = item["trade_date"]
        if (day in stored or day not in prior_days
                or str(item["snapshot_id"]) != str(row["snapshot_id"])):
            return False
        stored[day] = item
    if len(stored) != row.get("verified_rows"):
        return False
    current_prior = {day for day in current if day in prior_days}
    if current_prior != set(stored):
        return False
    for day, item in stored.items():
        if any(item[field] != getattr(current[day], field) for field in qfq.PRICE_FIELDS):
            return False
    missing = prior_days - set(stored)
    summary = row.get("report_summary") or {}
    prior_suspensions = set(summary.get("confirmed_suspensions", []))
    return (prior_suspensions == {str(day) for day in missing}
            and set(suspended) & prior_days == missing)


def _same_baseline(previous, current):
    fields = ("symbol", "start_date", "end_date", "status", "run_id", "snapshot_id",
              "published_start", "published_end", "verified_rows", "expected_dates", "checked_dates")
    return bool(current and all(previous.get(field) == current.get(field) for field in fields))


def _history_values(history):
    return [(item["trade_date"], item["open"], item["high"], item["low"], item["close"],
             item["snapshot_id"], item.get("quality")) for item in history]


def save_incremental(db, security, row, history, full_sohu, batches, expected, floor, end,
                     run_id, failures, attempt_details, attempted_sources, cleanup_failures,
                     *, report_path=None):
    """Atomically append new rows after rechecking the publication preconditions.

    The existing snapshot identifier represents the unchanged adjustment basis.
    Historical rows retain their original verification time and evidence.  The
    report separately records the current full-history equality check and the
    earlier validation that is being reused.
    """
    from . import qfq

    with db._connection() as conn:
        found = conn.execute("SELECT symbol FROM security WHERE symbol = %s FOR UPDATE",
                             (security.symbol,)).fetchone()
        if not found:
            raise ValueError(f"Unknown security: {security.symbol}")
        current = conn.execute(_CHECKPOINT_SQL, (security.symbol,)).fetchone()
        if not _same_baseline(row, current):
            raise RuntimeError("QFQ incremental checkpoint changed before publication")
        latest_history = _history(conn, row)
        if _history_values(latest_history) != _history_values(history):
            raise RuntimeError("QFQ incremental historical rows changed before publication")
        suspended = qfq._suspensions(conn, security.symbol, floor, end)
        if not history_matches(row, latest_history, full_sohu, expected, floor, end, suspended):
            raise RuntimeError("QFQ incremental history or suspension evidence no longer matches")

        new_floor = row["end_date"] + timedelta(days=1)
        new_expected = [day for day in expected if day > row["end_date"]]
        field_checks = {}
        verified, checked, issues = qfq._validate(
            security, batches, new_expected, new_floor, end, suspended, field_checks)
        if (checked != new_expected
                or not any(batch.source == "sohu" and qfq._source_contract_valid(
                    batch, security.symbol, new_floor, end) for batch in batches)
                or any(issue.get("severity", "error") == "error" for issue in issues)
                or any("sohu" not in field_checks[str(bar.date)]["supporting_sources"] for bar in verified)):
            raise RuntimeError("QFQ incremental new dates no longer have a complete Sohu-supported validation")
        # Keep one current source behind the entire published numerical series.
        sohu_rows = {bar.date: bar for bar in full_sohu.bars}
        if any(bar.date not in sohu_rows or any(
                getattr(bar, field) != getattr(sohu_rows[bar.date], field) for field in qfq.PRICE_FIELDS)
               for bar in verified):
            raise RuntimeError("QFQ incremental tail does not match the archived complete Sohu response")
        verified = [sohu_rows[bar.date] for bar in verified]
        for bar in verified:
            field_checks[str(bar.date)]["selected_source"] = "sohu"
        if failures:
            issues.append({"kind": "source_failure", "date": None, "severity": "warning",
                           "detail": {"failures": failures}})
        if cleanup_failures:
            issues.append({"kind": "source_cleanup_failure", "date": None, "severity": "warning",
                           "detail": {"failures": cleanup_failures}})

        reference = {"table": "qfq_checkpoint", "symbol": security.symbol, "run_id": str(run_id)}
        if report_path is not None:
            reference["path"] = str(Path(report_path).resolve())
        old_summary = row.get("report_summary") or {}
        prior_counts = old_summary.get("arbitration_counts")
        if prior_counts is None:
            # Older compact checkpoints omitted counts; unchanged row evidence
            # still contains each original price arbitration result.
            prior_counts = Counter(
                item["quality"].get("price_check", {}).get("arbitration_level")
                for item in latest_history if isinstance(item.get("quality"), dict))
            prior_counts.pop(None, None)
        arbitration_counts = Counter(prior_counts)
        arbitration_counts.update(proof["arbitration_level"] for proof in field_checks.values()
                                  if "arbitration_level" in proof)
        prior_dates = [day for day in expected if day <= row["end_date"]]
        history_check = {
            "method": "full_history_exact_ohlc", "source": "sohu",
            "source_raw_ids": full_sohu.raw_ids,
            "previous_snapshot_id": str(row["snapshot_id"]), "previous_run_id": str(row["run_id"]),
            "previous_window": {"start": row["start_date"], "end": row["end_date"]},
            "previous_report_ref": old_summary.get("report_ref"),
            "checked_rows": len(latest_history), "checked_dates": prior_dates,
            "prior_validation_reused": True,
        }
        total_rows = len(latest_history) + len(verified)
        report = _plain({
            "symbol": security.symbol, "status": "VERIFIED", "report_ref": reference,
            "window": {"start": floor, "end": end}, "rule_version": qfq.QFQ_RULE_VERSION,
            "collection_mode": "incremental", "collection_reason": "unchanged_history",
            "history_check": history_check,
            "reused_checked_dates": prior_dates,
            "sources": [batch.source for batch in batches], "attempted_sources": attempted_sources or [],
            "expected_dates": expected, "checked_dates": [*prior_dates, *checked], "field_checks": field_checks,
            "issues": issues, "failures": failures, "cleanup_failures": cleanup_failures or [],
            "attempt_failures": attempt_details or [],
            "source_raw_ids": {batch.source: batch.raw_ids for batch in batches},
            "source_metadata": {batch.source: batch.metadata for batch in batches},
            "confirmed_suspensions": sorted(suspended & set(expected)),
            "matching_rows": total_rows, "verified_rows": total_rows,
            "new_verified_rows": len(verified), "reused_verified_rows": len(latest_history),
            "arbitration_counts": dict(arbitration_counts),
        })
        if report_path is not None:
            path = Path(report_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".tmp")
            _durable_write(temporary, report)
            temporary.replace(path)
        conn.execute("""
            INSERT INTO qfq_checkpoint
                (symbol,start_date,end_date,status,run_id,expected_dates,checked_dates,report,report_summary)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (symbol) DO UPDATE SET
                start_date=EXCLUDED.start_date,end_date=EXCLUDED.end_date,status=EXCLUDED.status,
                run_id=EXCLUDED.run_id,expected_dates=EXCLUDED.expected_dates,
                checked_dates=EXCLUDED.checked_dates,report=EXCLUDED.report,
                report_summary=EXCLUDED.report_summary,updated_at=now()
            """, (security.symbol, floor, end, report["status"], run_id,
                    Jsonb(_plain(expected)), Jsonb(report["checked_dates"]), Jsonb(report), Jsonb(qfq_report_summary(report))))
        quality = {"source_raw_ids": report["source_raw_ids"],
                   "adjustment_anchor": "provider_latest_at_fetch",
                   "window": report["window"], "rule_version": qfq.QFQ_RULE_VERSION,
                   "continuity_source": "sohu", "history_check_ref": reference}
        with conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO daily_bar_qfq
                    (symbol,trade_date,open,high,low,close,snapshot_id,verified_run,quality)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, [(security.symbol, bar.date, bar.open, bar.high, bar.low, bar.close,
                        row["snapshot_id"], run_id, Jsonb({**quality, "price_check": field_checks[str(bar.date)]}))
                       for bar in verified])
        conn.execute("""
            UPDATE qfq_checkpoint SET snapshot_id=%s,published_start=%s,published_end=%s,
                published_run=%s,verified_rows=%s,published_at=now() WHERE symbol=%s
            """, (row["snapshot_id"], floor, end, run_id, total_rows, security.symbol))
        return report
