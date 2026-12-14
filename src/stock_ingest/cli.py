from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from pathlib import Path

# This module is the application entry point, not a reusable HTTP library.
# Use Windows' verified certificate store, including intermediate-chain fetching.
import truststore
truststore.inject_into_ssl()

import psycopg
from filelock import FileLock, Timeout
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from .config import Config
from .fallback import fetch_windows, pending_windows
from .metadata import fetch_industries, fetch_securities, industry_summary
from .models import Batch, CheckResult, Issue
from .qfq import collect_qfq_security, init_qfq_schema
from .runtime import StatusWriter, compact_qfq_result, configured_qfq_policy, load_state
from .providers import BaoStockProvider, EastMoneyProvider, ProviderError, SinaProvider, SohuProvider, TencentProvider
from .storage import Database
from .source_health import SourceHealth
from .transport import SourceError, Transport
from .validation import MULTISOURCE_RULE_VERSION, verify, verify_many


def emit(event: str, **fields):
    print(json.dumps({"event": event, **fields}, ensure_ascii=False, default=str), flush=True)


def check_collection_stop(config: Config) -> None:
    """Honor a durable stop request only at a complete security boundary.

    Leave the marker in place until the operator explicitly resumes collection.
    Reuse the existing interruption contract so the daemon cannot retry it.
    """
    if (config.data_dir / "collector.stop").exists():
        raise KeyboardInterrupt("collector.stop requested; committed checkpoints retained")


def _validated_symbols(values: list[str]) -> list[str]:
    if not values or any(not isinstance(value, str) for value in values):
        raise argparse.ArgumentTypeError("Symbols must be a nonempty list of strings")
    symbols = list(dict.fromkeys(value.strip().lower() for value in values))
    if not symbols or any(not re.fullmatch(r"(sh|sz|bj)\.\d{6}", x) for x in symbols):
        raise argparse.ArgumentTypeError("Use exchange-qualified codes: sh.600519,sz.000001,bj.920002")
    return symbols


def symbols_arg(value: str) -> list[str]:
    return sorted(_validated_symbols(value.split(",")))


def symbols_file_arg(value: str) -> list[str]:
    """Read a full retry selection without Windows' command-line size limit."""
    try:
        values = json.loads(Path(value).read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeError, ValueError) as error:
        raise argparse.ArgumentTypeError(f"Cannot read symbols JSON file: {type(error).__name__}") from error
    if not isinstance(values, list):
        raise argparse.ArgumentTypeError("Symbols file must contain a nonempty JSON array of strings")
    return _validated_symbols(values)


def init_database(config: Config) -> None:
    options = conninfo_to_dict(config.database_dsn)
    target = options.get("dbname")
    if target != "stock_ingest":
        raise ValueError("init-db creates only the dedicated stock_ingest database")
    options["dbname"] = "postgres"
    options.setdefault("connect_timeout", "10")
    with psycopg.connect(**options, autocommit=True) as connection:
        if not connection.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target,)).fetchone():
            connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(target)))
    db = Database(config.database_dsn)
    try:
        db.init_schema()
        if getattr(config, "qfq_enabled", False):
            init_qfq_schema(db)
    finally:
        close = getattr(db, "close", None)
        if close is not None:
            close()
    emit("database_ready", database=target)


def _selected(db: Database, symbols: list[str] | None):
    securities = db.get_securities(symbols)
    if not securities:
        raise ValueError("No securities in database; run sync-master first")
    if symbols and set(symbols) != {s.symbol for s in securities}:
        raise ValueError(f"Unknown securities: {sorted(set(symbols) - {s.symbol for s in securities})}")
    return securities


def _provenance(transport: Transport, batch):
    for raw_id in batch.raw_ids:
        if not re.fullmatch(r"[a-f0-9]{32}", raw_id):
            raise ValueError("Invalid archive ID")
        metadata = json.loads((transport.raw_dir / f"{raw_id}.json").read_text(encoding="utf-8"))
        body = (transport.raw_dir / f"{raw_id}.bin").read_bytes()
        if hashlib.sha256(body).hexdigest() != metadata["sha256"]:
            raise ValueError(f"Raw response hash mismatch: {raw_id}")


def retry_after_seconds(value, *, now: datetime | None = None) -> float | None:
    """Convert either Retry-After form without inventing a delay for bad headers."""
    if value is None or not str(value).strip():
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        try:
            until = parsedate_to_datetime(str(value))
            if until.tzinfo is None:
                until = until.replace(tzinfo=timezone.utc)
            seconds = (until - (now or datetime.now(timezone.utc))).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return None
    return max(0.0, seconds) if math.isfinite(seconds) else None


def failure_policy(exc: BaseException) -> dict:
    """Classify restart eligibility separately from the short per-request retry."""
    if isinstance(exc, KeyboardInterrupt):
        return {"restartable": False, "stop_reason": "user_interrupted"}
    if isinstance(exc, Timeout):
        return {"restartable": False, "stop_reason": "collector_lock_conflict"}
    if isinstance(exc, SourceError):
        status = exc.http_status
        delay = retry_after_seconds(exc.retry_after)
        extra = {"retry_after_seconds": delay} if delay is not None else {}
        if status in {401, 403}:
            return {"restartable": False, "stop_reason": "source_access_denied"}
        if status == 429:
            return {"restartable": True, "stop_reason": "source_rate_limited", **extra}
        if exc.retry_after:
            return {"restartable": True, "stop_reason": "source_retry_after", **extra}
        if status is not None:
            return {"restartable": status == 408 or 500 <= status < 600,
                    "stop_reason": "source_http_error"}
        # SDK transport wraps protocol/parser errors as SourceError; preserve
        # their permanent classification instead of retrying malformed data.
        if isinstance(exc.__cause__, (ValueError, TypeError, ImportError)):
            return {"restartable": False, "stop_reason": "source_parse_error"}
        if str(exc) in {"Unsupported redirect scheme", "Too many redirects"}:
            return {"restartable": False, "stop_reason": "source_redirect_error"}
        return {"restartable": True, "stop_reason": "source_transport_error"}
    if isinstance(exc, (ValueError, TypeError, ImportError, argparse.ArgumentError)):
        return {"restartable": False, "stop_reason": "configuration_or_data_error"}
    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        return {"restartable": True, "stop_reason": "database_connection_error"}
    if isinstance(exc, psycopg.Error):
        return {"restartable": False, "stop_reason": "database_error"}
    if isinstance(exc, OSError):
        return {"restartable": True, "stop_reason": "local_io_error"}
    return {"restartable": True, "stop_reason": "unexpected_error"}


def _attempt_operation(transport, provider, symbol, operation, attempts):
    """Retry transient transport failures only, after the shared gate's delay."""
    failures = []
    for attempt in range(1, attempts + 1):
        raw_before = len(transport.raw_ids)
        try:
            return operation(), failures, None
        except Exception as exc:
            policy = failure_policy(exc)
            failures.append({"attempt": attempt, "provider": type(provider).__name__,
                             "error": f"{type(exc).__name__}: {exc}",
                             "raw_id": getattr(exc, "raw_id", None),
                             "raw_ids": transport.raw_ids[raw_before:],
                             "http_status": getattr(exc, "http_status", None),
                             "retry_after": getattr(exc, "retry_after", None),
                             "retryable": policy["restartable"],
                             "stop_reason": policy["stop_reason"],
                             "retry_after_seconds": policy.get("retry_after_seconds")})
            transient = (isinstance(exc, SourceError) and policy["restartable"]
                         and not exc.retry_after and exc.http_status != 429)
            if not transient or attempt == attempts:
                return None, failures, exc
            emit("source_retry", symbol=symbol, provider=type(provider).__name__,
                 completed_attempt=attempt, next_attempt=attempt + 1)
    raise AssertionError("source_attempts must be positive")


class _ArchiveEvidenceError(Exception):
    """Keep local evidence faults outside provider fallback decisions."""


def fetch_source(transport, provider, symbol, start, end, attempts):
    health = getattr(transport, "source_health", None)
    source = getattr(provider, "source_family", None) or getattr(provider, "source", type(provider).__name__)
    paused = health.paused(source) if health is not None else None
    if paused is not None:
        # Reuse and recheck the actual archived rejection. No HTTP request or
        # synthetic response is generated for another price basis or stock.
        _provenance(transport, Batch(source, symbol, [], paused["raw_ids"]))
        paused_error = health.error(source, paused)

        def reject_paused():
            raise paused_error

        batch, failures, error = _attempt_operation(transport, provider, symbol, reject_paused, 1)
        for failure in failures:
            failure.update(raw_ids=list(paused["raw_ids"]), source_paused=True)
        return batch, failures, error

    def operation():
        batch = provider.fetch(symbol, start, end)
        try:
            _provenance(transport, batch)
        except (OSError, UnicodeError, ValueError, KeyError, TypeError) as error:
            raise _ArchiveEvidenceError() from error
        return batch

    batch, failures, error = _attempt_operation(transport, provider, symbol, operation, attempts)
    if isinstance(error, _ArchiveEvidenceError):
        raise error.__cause__
    if isinstance(error, (OSError, psycopg.Error)):
        raise error
    if (health is not None and isinstance(error, SourceError)
            and (error.http_status in {401, 403, 429} or error.retry_after)):
        raw_ids = list(dict.fromkeys([*(failures[-1].get("raw_ids", []) if failures else []),
                                     *([error.raw_id] if error.raw_id else [])]))
        _provenance(transport, Batch(source, symbol, [], raw_ids))
        health.pause(source, error, raw_ids, delay_seconds=retry_after_seconds(error.retry_after))
    return batch, failures, error


def trading_calendar(config, transport, bao, start, end):
    from .models import Batch
    from .runtime import _quarantine_state
    cache_path = config.data_dir / "calendar.json"
    # Syntax corruption is preserved by load_state, which can recover a durable
    # backup. Permission and other I/O errors propagate; they are not cache misses.
    cached = load_state(cache_path)
    if cached is not None:
        try:
            cache_start, cache_end = date.fromisoformat(cached["start"]), date.fromisoformat(cached["end"])
            days = [date.fromisoformat(d) for d in cached["trading_dates"]]
            if (cache_start > cache_end or days != sorted(set(days))
                    or any(not cache_start <= d <= cache_end for d in days)
                    or not isinstance(cached["raw_ids"], list) or not cached["raw_ids"]):
                raise ValueError("Invalid cached calendar")
            if cache_start <= start and cache_end >= end:
                _provenance(transport, Batch("baostock", "calendar", [], cached["raw_ids"]))
                bao.last_raw_ids = cached["raw_ids"]
                return [d for d in days if start <= d <= end]
        except (FileNotFoundError, UnicodeError, ValueError, KeyError, TypeError):
            # Preserve the invalid cache and original evidence, then obtain a new
            # fully checked calendar instead of permanently blocking the daemon.
            _quarantine_state(cache_path)
    days, failures, error = _attempt_operation(transport, bao, "trading_calendar",
        lambda: bao.trading_dates(start, end), config.source_attempts)
    if error is not None:
        raise error
    # BaoStockProvider.trading_dates checks every calendar day, including closed
    # days, before returning. Only successful, well-formed results with intact
    # archived evidence may replace the cache; source errors remain fail-closed.
    if (not isinstance(days, list) or any(type(d) is not date for d in days)
            or days != sorted(set(days)) or any(not start <= d <= end for d in days)
            or not isinstance(bao.last_raw_ids, list) or not bao.last_raw_ids):
        raise ValueError("Invalid fetched calendar")
    _provenance(transport, Batch("baostock", "calendar", [], bao.last_raw_ids))
    cache = {"start": str(start), "end": str(end), "trading_dates": [str(d) for d in days],
              "raw_ids": bao.last_raw_ids, "stored_at": datetime.now(timezone.utc).isoformat()}
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    if not StatusWriter(cache_path).save(cache):
        raise OSError(f"Cannot persist calendar cache: {cache.get('last_status_write_error', 'unknown write error')}")
    return days


def collect(config: Config, db: Database, transport: Transport, args) -> int:
    check_collection_stop(config)
    securities = _selected(db, args.symbols)
    qfq_enabled = getattr(config, "qfq_enabled", False)
    price_bases = ["unadjusted", "qfq"] if qfq_enabled else ["unadjusted"]
    qfq_policy = configured_qfq_policy(config)
    optional_markets = set(getattr(config, "optional_markets", []))
    if qfq_enabled:
        # Finish the required markets before spending requests on deferrable
        # ones; stable sorting retains the established order within each group.
        securities.sort(key=lambda security: security.symbol[:2] in optional_markets)
    floor = args.start or config.start_date
    if floor < config.start_date:
        raise ValueError(f"start cannot precede configured start {config.start_date}")
    cutoff = config.publication_cutoff()
    requested_end = args.end or cutoff
    if requested_end > cutoff or requested_end < floor:
        raise ValueError(f"end must be between {floor} and publication cutoff {cutoff}")
    transport.source_health = SourceHealth(config.data_dir, requested_end)
    bao = BaoStockProvider(transport)
    tencent, sina = TencentProvider(transport), SinaProvider(transport)
    providers = {"baostock": bao, "tencent": tencent, "sina": sina,
                 "eastmoney": EastMoneyProvider(transport), "sohu": SohuProvider(transport)}
    fallback_routing = getattr(config, "daily_fallback_sources", {})
    amount_tolerance = getattr(config, "amount_tolerance_cny", Decimal("0"))
    validation_options = {"amount_tolerance_cny": amount_tolerance}
    fallback_failure_streaks = Counter()
    disabled_fallbacks = set()
    run_id = None
    summary = {"processed": 0, "skipped": 0, "verified_rows": 0, "expected_sessions": 0,
               "checked_sessions": 0, "source_failures": 0, "retry_attempts": 0, "errors": 0, "warnings": 0,
               "transient_source_failures": 0, "permanent_source_failures": 0,
               "retry_symbols": [], "review_symbols": [], "position": 0, "total_symbols": len(securities),
               "fallback_requests": 0, "fallback_resolved": 0, "disabled_fallback_sources": []}
    summary.update(optional_markets=sorted(optional_markets), deferred_symbols=[], deferred_errors=0,
                   validation_errors=0)
    summary["price_bases"] = price_bases
    summary["qfq_policy"] = qfq_policy
    if qfq_enabled:
        summary["qfq"] = {"processed": 0, "skipped": 0, "verified_symbols": 0,
                          "pending_symbols": 0, "verified_rows": 0, "expected_sessions": 0,
                          "checked_sessions": 0, "errors": 0, "validation_errors": 0,
                          "deferred_errors": 0, "warnings": 0, "source_failures": 0,
                          "retry_attempts": 0, "transient_source_failures": 0,
                          "permanent_source_failures": 0, "start": str(config.start_date),
                          "total_symbols": len(securities), "unprocessed": len(securities)}
    try:
        # QFQ is a full historical snapshot even when --start narrows raw repair.
        calendar_floor = config.start_date if qfq_enabled else floor
        calendar = trading_calendar(config, transport, bao, calendar_floor, requested_end)
        if not calendar:
            emit("no_trading_sessions", start=calendar_floor, end=requested_end,
                 price_bases=price_bases, qfq_policy=qfq_policy)
            return 0
        end = max(calendar)
        if qfq_enabled:
            summary["qfq"]["end"] = str(end)
        symbols = [s.symbol for s in securities]
        summary["symbols_requested"] = symbols
        industry_status = db.get_industry_status(symbols)
        industry_pending = {s: industry_status.get(s, "missing") for s in symbols
                            if industry_status.get(s) != "mapped" and s[:2] not in optional_markets}
        optional_industry_pending = {s: industry_status.get(s, "missing") for s in symbols
                                     if industry_status.get(s) != "mapped" and s[:2] in optional_markets}
        if args.refresh or args.start:
            starts = {s: floor for s in symbols}
        else:
            starts = db.next_start_dates(symbols, floor)
        known_optional_pending = set()
        if optional_markets and not args.refresh:
            groups = {}
            for symbol in symbols:
                if symbol[:2] in optional_markets and starts[symbol] <= end:
                    groups.setdefault(starts[symbol], []).append(symbol)
            for pending_start, group in groups.items():
                known_optional_pending.update(db.pending_checkpoint_symbols(group, pending_start, end))
        run_id = db.start_run(calendar_floor, end, symbols, {
            "price_basis": "unadjusted", "price_bases": price_bases,
            "qfq_policy": qfq_policy,
            "qfq_sources": getattr(config, "qfq_sources", {}) if qfq_enabled else {},
            "qfq_start": str(config.start_date) if qfq_enabled else None,
            "post_request_delay_seconds": config.post_request_delay_seconds,
            "http_proxy_mode": config.http_proxy_mode, "calendar_raw_ids": bao.last_raw_ids,
            "source_attempts": config.source_attempts,
            "routing": config.daily_sources,
            "fallback_routing": fallback_routing,
            "validation_rules": {"primary": "dual_source_v1", "fallback": MULTISOURCE_RULE_VERSION},
            "amount_tolerance_cny": str(amount_tolerance),
            "refresh": args.refresh, "industry_pending": industry_pending,
            "optional_markets": sorted(optional_markets), "optional_industry_pending": optional_industry_pending})
        emit("run_started", run_id=run_id, symbols=len(symbols), start=calendar_floor, end=end,
             raw_start=floor,
             industry_pending=len(industry_pending), symbols_requested=symbols,
             fallback_routing=fallback_routing, price_bases=price_bases, qfq_policy=qfq_policy,
             optional_markets=sorted(optional_markets), optional_industry_pending=len(optional_industry_pending),
             selection="all" if args.symbols is None else "subset")
        consecutive_failures = 0
        terminal_policy = None
        requested_delay = None
        stop_requested = False
        for position, security in enumerate(securities, 1):
            check_collection_stop(config)
            start = starts[security.symbol]
            raw_skip_reason = None
            if start > end or (not args.refresh and not db.pending_symbols(start, end, [security.symbol])):
                raw_skip_reason = "already_current" if start > end else "already_verified"
            elif security.symbol in known_optional_pending:
                raw_skip_reason = "optional_market_pending"
            result = CheckResult()
            failures, attempted_sources = [], []
            multi_used = unresolved = retry_security = False
            validation_errors = 0
            if raw_skip_reason is None:
                source_names = config.daily_sources[security.symbol[:2]] + fallback_routing.get(security.symbol[:2], [])
                primary = secondary = None
                batches = []
                attempted_sources = []
                unavailable_sources = []
                multi_used = False
                failures = []
                recovered = []
                retryable_source_errors = []
                stop_requested = False
                for index, source_name in enumerate(source_names):
                    role = ("primary", "secondary")[index] if index < 2 else "fallback"
                    if index >= 2:
                        if (not any(i.severity == "error" for i in result.issues)
                                and set(result.expected_dates).issubset(result.checked_dates)):
                            break
                        multi_used = True
                        if source_name in disabled_fallbacks:
                            unavailable_sources.append({"source": source_name, "reason": "run_circuit_open"})
                            continue
                        summary["fallback_requests"] += 1
                        windows = pending_windows(result, start, end)
                        emit("fallback_started", symbol=security.symbol, source=source_name,
                             source_number=index + 1, maximum_sources=len(source_names),
                             windows=[{"start": str(left), "end": str(right)} for left, right in windows],
                             reasons=sorted({i.kind for i in result.issues if i.severity == "error"}))
                    provider = providers[source_name]
                    attempted_sources.append(source_name)
                    if index >= 2:
                        batch, attempts_failed, error = fetch_windows(
                            fetch_source, transport, provider, security.symbol, windows, config.source_attempts)
                    else:
                        batch, attempts_failed, error = fetch_source(
                            transport, provider, security.symbol, start, end, config.source_attempts)
                    if role == "primary": primary = batch
                    elif role == "secondary": secondary = batch
                    if batch is not None:
                        batches.append(batch)
                    summary["retry_attempts"] += len(attempts_failed) if error is None else max(0, len(attempts_failed) - 1)
                    if error is not None:
                        if security.symbol[:2] in optional_markets and not isinstance(error, (SourceError, ProviderError)):
                            # Deferring market data must not hide local I/O, damaged
                            # archive evidence or unexpected programming failures.
                            raise error
                        failures.append({"role": role, "source": source_name, "attempts": attempts_failed,
                                         "price_basis": "unadjusted", "failure_scope": "source"})
                        unavailable_sources.append({"source": source_name, "reason": "fetch_failed", "attempts": attempts_failed})
                        policy = failure_policy(error)
                        retryable_source_errors.append(isinstance(error, SourceError) and policy["restartable"])
                        summary["transient_source_failures" if policy["restartable"] else "permanent_source_failures"] += 1
                        if index >= 2:
                            fallback_failure_streaks[source_name] += 1
                            if fallback_failure_streaks[source_name] >= config.consecutive_failure_limit:
                                disabled_fallbacks.add(source_name)
                                summary["disabled_fallback_sources"] = sorted(disabled_fallbacks)
                                emit("fallback_disabled", source=source_name, reason="consecutive_source_failures",
                                     failures=fallback_failure_streaks[source_name])
                        if policy.get("retry_after_seconds") is not None:
                            requested_delay = max(requested_delay or 0, policy["retry_after_seconds"])
                        # Access refusals and rate limits pause this source in
                        # fetch_source. Other independent sources still get a
                        # chance to supply the required cross-source evidence.
                    elif attempts_failed:
                        recovered.append({"role": role, "attempts": attempts_failed})
                    if error is None and index >= 2:
                        fallback_failure_streaks[source_name] = 0
                    if index >= 1:
                        # Known wrappers of one upstream cannot certify each other,
                        # even on the fast path before any fallback is requested.
                        if primary is not None and secondary is not None:
                            multi_used = multi_used or (
                                primary.metadata.get("source_family", primary.source)
                                == secondary.metadata.get("source_family", secondary.source))
                        result = (verify_many(security, batches, calendar, start, end, **validation_options) if multi_used
                                  else verify(security, primary, secondary, calendar, start, end, **validation_options))
                result = (verify_many(security, batches, calendar, start, end, **validation_options) if multi_used
                          else verify(security, primary, secondary, calendar, start, end, **validation_options))
                # A missing peer can be repaired by refetching it. Independent
                # data/parse errors require review, even if another source timed out.
                unresolved = any(i.severity == "error" for i in result.issues)
                retry_kinds = {"source_unavailable", "missing_session", "insufficient_sources"} if multi_used else {"source_unavailable"}
                retry_security = (bool(retryable_source_errors) and all(retryable_source_errors)
                                  and (unresolved or not multi_used)
                                  and not any(i.severity == "error" and i.kind not in retry_kinds
                                              for i in result.issues))
                for failure in failures:
                    # Multi-source validation reports unresolved dates itself. A failed
                    # redundant source must not block independently verified dates.
                    result.issues.append(Issue(security.symbol, "fetch_failed", failure,
                                               severity="warning" if multi_used else "error"))
                for recovery in recovered:
                    result.issues.append(Issue(security.symbol, "source_retry_recovered", recovery, severity="warning"))
                if multi_used:
                    for proof in result.field_checks.values():
                        proof["attempted_sources"] = attempted_sources
                        proof["unavailable_sources"] = unavailable_sources
                    db.save_multi_result(run_id, security.symbol, batches, result, start, end)
                    if not unresolved and set(result.expected_dates).issubset(result.checked_dates):
                        summary["fallback_resolved"] += 1
                else:
                    db.save_result(run_id, security.symbol, primary, secondary, result, start, end)
                validation_errors = sum(i.severity == "error" for i in result.issues)
            raw_errors = validation_errors
            raw_retry = retry_security
            qfq_result = None
            if qfq_enabled and not stop_requested:
                qfq_result = collect_qfq_security(
                    config, db, transport, security, calendar, config.start_date, end, run_id,
                    refresh=args.refresh, fetch_source=fetch_source, failure_policy=failure_policy)
                if qfq_result.get("status") not in {"VERIFIED", "PENDING", "SKIPPED"}:
                    raise ValueError("Invalid qfq collection status")
                qfq_errors = qfq_result["errors"]
                if qfq_result["status"] == "PENDING" and not qfq_errors:
                    raise ValueError("Pending qfq data must report its unresolved errors")
                qfq_summary = summary["qfq"]
                qfq_summary["skipped" if qfq_result["status"] == "SKIPPED" else "processed"] += 1
                qfq_summary["unprocessed"] -= 1
                qfq_summary["pending_symbols" if qfq_result["status"] == "PENDING" else "verified_symbols"] += 1
                for field in ("verified_rows", "expected_sessions", "checked_sessions", "warnings",
                              "source_failures", "retry_attempts", "transient_source_failures",
                              "permanent_source_failures"):
                    qfq_summary[field] += qfq_result[field]
                qfq_summary["validation_errors"] += qfq_errors
                qfq_summary["deferred_errors" if security.symbol[:2] in optional_markets else "errors"] += qfq_errors
                for field in ("retry_attempts", "transient_source_failures", "permanent_source_failures"):
                    summary[field] += qfq_result[field]
                validation_errors += qfq_errors
                # A transport-only failure in one basis must not turn a data
                # conflict in the other basis into automatic retry work.
                requires_review = (bool(raw_errors and not raw_retry)
                                   or bool(qfq_errors and not qfq_result["retryable"]))
                retry_security = (raw_retry or bool(qfq_errors and qfq_result["retryable"])) and not requires_review
                if qfq_result["stop_policy"]:
                    stop_requested = True
                    terminal_policy = qfq_result["stop_policy"]
                    delay = terminal_policy.get("retry_after_seconds")
                    if delay is not None:
                        requested_delay = max(requested_delay or 0, delay)
            if raw_skip_reason and (qfq_result is None or qfq_result["status"] == "SKIPPED"):
                summary["skipped"] += 1
                summary["position"] = position
                deferred = raw_skip_reason == "optional_market_pending"
                if deferred:
                    summary["deferred_symbols"].append(security.symbol)
                emit("security_skipped", position=position, total=len(securities), symbol=security.symbol,
                     start=start, end=end, reason=raw_skip_reason, deferred=deferred,
                     price_bases=price_bases, qfq=compact_qfq_result(qfq_result),
                     processed=summary["processed"], skipped=summary["skipped"])
                continue
            # Publication/checkpoint validation remains strict. This policy only
            # controls whether an unresolved market blocks the requested scope.
            deferred = security.symbol[:2] in optional_markets and (validation_errors > 0
                        or raw_skip_reason == "optional_market_pending")
            errors = 0 if deferred else validation_errors
            summary["validation_errors"] += validation_errors
            if deferred:
                summary["deferred_symbols"].append(security.symbol)
                summary["deferred_errors"] += validation_errors
                retry_security = False
            warnings = sum(i.severity == "warning" for i in result.issues) + (qfq_result["warnings"] if qfq_result else 0)
            summary["processed"] += 1
            summary["position"] = position
            if retry_security:
                summary["retry_symbols"].append(security.symbol)
            elif errors:
                summary["review_symbols"].append(security.symbol)
            summary["verified_rows"] += len(result.verified)
            summary["expected_sessions"] += len(result.expected_dates)
            summary["checked_sessions"] += len(result.checked_dates)
            summary["source_failures"] += len(failures) + (qfq_result["source_failures"] if qfq_result else 0)
            summary["errors"] += errors
            summary["warnings"] += warnings
            # Optional-source outages are bounded per source, not a reason to
            # abandon the rest of the market after three otherwise good stocks.
            # Keep each basis' unresolved transport state separate. A replaced
            # QFQ source is only a diagnostic, even if raw has a data conflict.
            raw_source_unresolved = (bool(raw_errors)
                                     and any(failure["role"] != "fallback" for failure in failures))
            qfq_source_unresolved = bool(qfq_result and qfq_result["status"] == "PENDING"
                                         and qfq_result.get("unresolved_source_failure", False))
            unresolved_source_failure = (not deferred and (raw_source_unresolved or qfq_source_unresolved))
            consecutive_failures = consecutive_failures + 1 if unresolved_source_failure else 0
            emit("security_checked", position=position, total=len(securities), symbol=security.symbol,
                 start=start, end=end, expected=len(result.expected_dates), verified=len(result.verified),
                 checked=len(result.checked_dates), errors=errors, warnings=warnings,
                 validation_errors=validation_errors, deferred=deferred,
                 failure_details=[*failures, *(qfq_result.get("failure_details", []) if qfq_result else [])],
                 sources_attempted=attempted_sources, price_bases=price_bases,
                 raw_status="SKIPPED" if raw_skip_reason else "PENDING" if raw_errors else "VERIFIED",
                  qfq=compact_qfq_result(qfq_result),
                 fallback_used=multi_used, fallback_resolved=multi_used and not unresolved)
            if stop_requested or consecutive_failures >= config.consecutive_failure_limit:
                summary["stopped_reason"] = (terminal_policy["stop_reason"] if terminal_policy
                                             else "consecutive_source_failures")
                break
        # Observe a request raised while the final security was being saved,
        # including an already-current security that used the continue branch.
        check_collection_stop(config)
        summary["industry_pending"] = industry_pending
        summary["optional_industry_pending"] = optional_industry_pending
        summary["unprocessed"] = len(symbols) - summary["processed"] - summary["skipped"]
        # A stopped run must still offer its untouched tail, without adding
        # previously visited validation failures back to the retry scope.
        summary["retry_symbols"] = list(dict.fromkeys(
            [*summary["retry_symbols"], *[symbol for symbol in symbols[summary["position"]:]
                                        if symbol[:2] not in optional_markets]]))
        summary["review_symbols"] = list(dict.fromkeys(summary["review_symbols"]))
        # A provider limit or an aborted traversal is never certified as done,
        # including when it happened while processing an optional market.
        status = "completed" if (not summary["errors"] and not industry_pending
                                 and not summary["unprocessed"] and not stop_requested) else "incomplete"
        summary["restartable"] = (terminal_policy["restartable"] if terminal_policy
                                  else status != "completed" and (bool(summary["retry_symbols"])
                                       if qfq_enabled or any(fallback_routing.values()) else summary["transient_source_failures"] > 0))
        summary["stop_reason"] = (summary.get("stopped_reason") or
                                  ("completed" if status == "completed" else
                                   "transient_source_failures" if summary["restartable"] else
                                   "permanent_source_failures" if summary["permanent_source_failures"] and not any(fallback_routing.values()) else
                                   "pending_data_review"))
        if summary["restartable"] and requested_delay is not None:
            summary["retry_after_seconds"] = requested_delay
        db.finish_run(run_id, status, summary)
        report = db.get_summary(run_id)
        report_dir = config.data_dir / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        report_path = report_dir / f"{run_id}.json"
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        emit("run_finished", run_id=run_id, status=status, report=str(report_path), **summary)
        return 0 if status == "completed" else 2
    except BaseException as exc:
        if run_id:
            try:
                summary["unprocessed"] = len(securities) - summary["processed"] - summary["skipped"]
                db.finish_run(run_id, "interrupted" if isinstance(exc, KeyboardInterrupt) else "failed",
                              {**summary, "error": f"{type(exc).__name__}: {exc}", **failure_policy(exc)})
            except Exception as finish_error:
                # An unavailable database must not hide the original cause.
                emit("run_record_warning", run_id=run_id, message=f"{type(finish_error).__name__}: {finish_error}")
        raise
    finally:
        try:
            bao.close()
        except Exception as exc:
            emit("provider_close_warning", message=str(exc))


def sync_metadata_if_due(config: Config, db: Database, transport: Transport) -> None:
    """Refresh on a new Shanghai day or when its publication cutoff advances."""
    from .models import Batch
    instant = datetime.now(timezone.utc)
    as_of = instant.astimezone(timezone(timedelta(hours=8))).date()
    publication_cutoff = config.publication_cutoff(instant)
    cache_path = config.data_dir / "metadata-sync.json"
    cached = load_state(cache_path)
    optional_markets = set(getattr(config, "optional_markets", []))
    cached_deferred = cached.get("optional_industry_pending", {}) if cached else {}
    policy_compatible = (isinstance(cached_deferred, dict)
                         and all(symbol[:2] in optional_markets for symbol in cached_deferred))
    # A morning catch-up snapshot cannot prove that the evening universe
    # includes listings added later that day. Old caches without this cutoff
    # also need one fresh snapshot. Reuse remains safe within the same scope.
    if (cached and cached.get("as_of") == str(as_of)
            and cached.get("publication_cutoff") == str(publication_cutoff)
            and cached.get("completed") is True and policy_compatible):
        try:
            if not cached.get("raw_ids"):
                raise ValueError("Metadata evidence missing")
            _provenance(transport, Batch("metadata", "snapshot", [], cached["raw_ids"]))
            emit("metadata_already_synced", as_of=as_of, publication_cutoff=publication_cutoff,
                 stocks=cached.get("stocks"))
            return
        except (OSError, ValueError, KeyError):
            # A damaged local cache cannot authorize reusing old source evidence.
            pass
    emit("metadata_sync_started", as_of=as_of, publication_cutoff=publication_cutoff)
    before = len(transport.raw_ids)
    securities = fetch_securities(transport)
    db.sync_security_snapshot(securities)
    industries = fetch_industries(transport, [s.symbol for s in securities], as_of)
    if len(industries) != len(securities) or {i.symbol for i in industries} != {s.symbol for s in securities}:
        raise ValueError("Industry synchronization did not cover the current security universe")
    db.upsert_industries(industries)
    optional_pending = {i.symbol: i.status for i in industries
                        if i.status != "mapped" and i.symbol[:2] in optional_markets}
    complete = all(i.status == "mapped" or i.symbol[:2] in optional_markets for i in industries)
    if complete:
        StatusWriter(cache_path).save({"as_of": str(as_of), "completed": True,
            "publication_cutoff": str(publication_cutoff),
            "stocks": len(securities), "raw_ids": transport.raw_ids[before:],
            "optional_industry_pending": optional_pending, "optional_markets": sorted(optional_markets)})
    emit("metadata_sync_finished", as_of=as_of, publication_cutoff=publication_cutoff, stocks=len(securities),
         completed=complete, industries=industry_summary(industries), optional_industry_pending=optional_pending)


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="A-share collection; only cross-verified prices are published")
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init-db", help="Create dedicated database and tables")
    commands.add_parser("sync-master", help="Collect all official exchange security lists")
    industry = commands.add_parser("sync-industries", help="Download and validate current Shenwan snapshot")
    industry.add_argument("--symbols", type=symbols_arg)
    collecting = commands.add_parser("collect", help="Collect pending and new sessions; resume automatically")
    selection = collecting.add_mutually_exclusive_group()
    selection.add_argument("--symbols", type=symbols_arg)
    selection.add_argument("--symbols-file", dest="symbols", type=symbols_file_arg,
                           help="Read the selected securities from a UTF-8 JSON array")
    collecting.add_argument("--start", type=date.fromisoformat)
    collecting.add_argument("--end", type=date.fromisoformat)
    collecting.add_argument("--refresh", action="store_true", help="Revalidate the full requested range")
    collecting.add_argument("--sync-metadata", action="store_true", help="Refresh current stocks/industries on a new Shanghai day or publication cutoff")
    status = commands.add_parser("status", help="Show the most recent run or specified run")
    status.add_argument("--run-id")
    transport = db = None
    try:
        try:
            args = parser.parse_args(argv)
        except SystemExit as exc:
            if exc.code:
                emit("error", message="Invalid command-line arguments", restartable=False,
                     stop_reason="configuration_error")
            return int(exc.code or 0)
        try:
            config = Config.load(args.config)
        except (FileNotFoundError, KeyError, AttributeError) as exc:
            raise ValueError(f"Invalid configuration {args.config}: {exc}") from exc
        if args.command == "collect":
            check_collection_stop(config)
        db = Database(config.database_dsn, amount_tolerance_cny=config.amount_tolerance_cny)
        if args.command == "status":
            emit("status", report=db.get_summary(args.run_id) if args.run_id else db.latest_summary())
            return 0
        # Lock spans the entire collector, including every provider and retry command.
        with FileLock(str(config.root / ".collector.lock"), timeout=0):
            if args.command == "init-db":
                init_database(config)
                return 0
            transport = Transport(config.data_dir, config.post_request_delay_seconds,
                                  config.request_timeout_seconds, config.http_proxy_mode)
            if args.command == "sync-master":
                securities = fetch_securities(transport)
                db.sync_security_snapshot(securities)
                emit("master_synced", stocks=len(securities), markets=dict(Counter(s.symbol[:2] for s in securities)))
                return 0
            if args.command == "sync-industries":
                securities = _selected(db, args.symbols)
                as_of = datetime.now(timezone(timedelta(hours=8))).date()
                industries = fetch_industries(transport, [s.symbol for s in securities], as_of)
                db.upsert_industries(industries)
                summary = industry_summary(industries)
                emit("industries_synced", summary=summary)
                return 0 if all(i.status == "mapped" for i in industries) else 2
            if getattr(config, "qfq_enabled", False):
                init_qfq_schema(db)
            if args.sync_metadata:
                sync_metadata_if_due(config, db, transport)
            return collect(config, db, transport, args)
    except Timeout:
        emit("error", message="Another collector holds .collector.lock; no parallel collection allowed",
             restartable=False, stop_reason="collector_lock_conflict")
        return 2
    except KeyboardInterrupt:
        emit("interrupted", message="Committed checkpoints retained; rerun collect to resume",
             restartable=False, stop_reason="user_interrupted")
        return 130
    except Exception as exc:
        emit("error", message=f"{type(exc).__name__}: {exc}", **failure_policy(exc))
        return 2
    finally:
        try:
            if transport is not None:
                transport.close()
        finally:
            close = getattr(db, "close", None)
            if close is not None:
                close()


if __name__ == "__main__":
    sys.exit(main())
