"""Incremental sector collection, independently stoppable from stock quotes."""
from __future__ import annotations

import argparse
import json
import os
import time
from collections import Counter
from dataclasses import replace
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import truststore
from filelock import FileLock, Timeout

from .board_provider import EastmoneyBoards, ThsBoards, BoardProviderError, number
from .board_storage import BoardDatabase
from .board_validation import verify_sector_bars
from .config import Config
from .transport import Transport


DEFAULT_TYPES = {"eastmoney": ["industry", "concept"], "ths": ["industry", "concept"],
                 "shenwan": ["industry_l1", "industry_l2", "industry_l3"]}


class StopRequested(Exception):
    pass


class CheckedTransport(Transport):
    """Check the independent stop marker between every pagination request."""
    def __init__(self, *args, check_stop, **kwargs):
        super().__init__(*args, **kwargs)
        self.check_stop = check_stop

    def get(self, *args, **kwargs):
        self.check_stop()
        result = super().get(*args, **kwargs)
        self.check_stop()
        return result


def error_metadata(error):
    """Keep safe exception identity for the scheduled recovery controller."""
    types, statuses, seen = [], [], set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        types.append(type(error).__name__)
        status = getattr(error, "http_status", None)
        if isinstance(status, int):
            statuses.append(status)
        error = error.__cause__ or error.__context__
    return {"error_types": types, "http_statuses": statuses}


def utcnow():
    return datetime.now(timezone.utc)


def ensure_board_calendar(cfg, data_dir, start, end, collector, settings):
    """Maintain the longer index calendar without overwriting stock state."""
    from .cli import trading_calendar
    from .providers import BaoStockProvider
    transport = CheckedTransport(data_dir, check_stop=collector.check_stop,
        delay=max(3, float(settings.get("board_post_request_delay_seconds", 3))),
        timeout=cfg.request_timeout_seconds,
        proxy_mode=settings.get("board_http_proxy_mode", cfg.http_proxy_mode))
    bao = BaoStockProvider(transport)
    try:
        collector.check_stop()
        days = trading_calendar(replace(cfg, data_dir=data_dir, start_date=start), transport, bao, start, end)
        collector.check_stop()
        collector.event("calendar_ready", start=start, end=end, trading_days=len(days))
    finally:
        bao.close()
        transport.close()


def write_status(path, value):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, default=str)
        stream.flush()
        os.fsync(stream.fileno())
    # Windows readers/antivirus can briefly hold a handle without delete sharing.
    # Keep the previous valid JSON intact and retry the atomic replacement.
    for attempt in range(10):
        try:
            temporary.replace(path)
            return
        except PermissionError:
            if attempt == 9:
                raise
            time.sleep(0.1)


def missing_windows(start, end, completed, latest=None, overlap_days=7):
    """Subtract committed intervals, preserving holes before newer successes."""
    intervals = sorted((row["requested_start"], row["requested_end"]) for row in completed)
    remaining, cursor = [], start
    for left, right in intervals:
        if right < cursor or left > end:
            continue
        if left > cursor:
            remaining.append((cursor, min(end, left-timedelta(days=1))))
        cursor = max(cursor, right+timedelta(days=1))
        if cursor > end:
            break
    if cursor <= end:
        remaining.append((cursor, end))
    if latest is not None and latest >= start:
        remaining.append((max(start, min(latest, end)-timedelta(days=overlap_days-1)), end))
    merged = []
    for left, right in sorted(remaining):
        if left > right:
            continue
        if merged and left <= merged[-1][1]+timedelta(days=1):
            merged[-1] = (merged[-1][0], max(right, merged[-1][1]))
        else:
            merged.append((left, right))
    windows = []
    for left, right in merged:
        while left <= right:
            boundary = min(right, date(left.year, 12, 31))
            windows.append((left, boundary))
            left = boundary+timedelta(days=1)
    return windows


class Collector:
    def __init__(self, db, data_dir, *, attempts=2, failure_limit=3, sleep=time.sleep):
        self.db, self.data_dir = db, Path(data_dir)
        self.attempts, self.failure_limit, self.sleep = attempts, failure_limit, sleep
        self.stop_path = self.data_dir / "collector.stop"
        self.verification_failures = {}
        self.state = {"status": "RUNNING", "started_at": utcnow().isoformat(),
                      "boards": 0, "bar_rows": 0, "member_snapshots": 0,
                      "errors": [], "incomplete": [], "current": None}

    def incomplete(self, board, dataset, reason, **details):
        """Keep partial coverage separate from failures, but include it in run status."""
        item = {**{key: board[key] for key in ("source", "board_type", "code")},
                "dataset": dataset, "reason": reason, **details}
        if item not in self.state["incomplete"]:
            self.state["incomplete"].append(item)

    def source_status(self, source):
        errors = [item for item in self.state["errors"] if item.get("source") == source]
        partial = [item for item in self.state["incomplete"] if item.get("source") == source]
        return ("PARTIAL" if errors or partial else "SUCCESS",
                {"error_count": len(errors), "incomplete_count": len(partial)})

    @staticmethod
    def _observation_rows(rows, board, start, end):
        if not isinstance(rows, list):
            raise BoardProviderError("Verification channel did not return a row list")
        output, seen = [], set()
        for row in rows:
            if not isinstance(row, dict):
                raise BoardProviderError("Malformed verification observation")
            day = row.get("trade_date")
            if (not isinstance(day, date) or isinstance(day, datetime) or day in seen
                    or not start <= day <= end):
                raise BoardProviderError("Invalid/duplicate/out-of-range verification date")
            seen.add(day)
            if any(key in row and row[key] != board[key] for key in ("source", "board_type", "code")):
                raise BoardProviderError("Verification row belongs to another index")
            raw_ids = row.get("raw_ids")
            if (not isinstance(raw_ids, (list, tuple)) or not raw_ids
                    or any(not isinstance(raw, str) or not raw.strip() for raw in raw_ids)):
                raise BoardProviderError("Verification observation lacks raw evidence")
            close = number(row.get("close"))
            if close <= 0:
                raise BoardProviderError("Verification close must be positive")
            output.append({**row, "close": close, "raw_ids": list(raw_ids)})
        return output

    def verify(self, provider, board, rows, start, end):
        """Use established identity mappings, and retain failed checks as failures."""
        channels = [channel for channel in getattr(provider, "verification_channels", [])
                    if board["board_type"] in channel.TYPES]
        def distributed_rows(channel):
            if channel.source != provider.source:
                raise BoardProviderError("Verification channel belongs to another index publisher")
            return channel.bars(board, start, end)
        checks = [(channel.channel, channel.source_family, True,
                   lambda channel=channel: distributed_rows(channel)) for channel in channels]
        # Keep official observations even when another distributor is present:
        # that distributor can fail or omit dates needed by the published index.
        observer = getattr(provider, "close_observations", None)
        if callable(observer):
            checks.append((f"{provider.source}_analysis", provider.source, False,
                           lambda: observer(board, start, end)))
        batches = []
        for channel, family, independent, fetch in checks:
            batch = {**{key: board[key] for key in ("source", "board_type", "code")},
                     "channel": channel, "source_family": family, "independent": independent, "rows": []}
            if self.verification_failures.get(channel, 0) >= self.failure_limit:
                batch["error"] = "verification_circuit_open"
                self.incomplete(board, "verification", batch["error"], channel=channel)
            else:
                try:
                    batch["rows"] = self._observation_rows(self.retry(fetch), board, start, end)
                    self.verification_failures[channel] = 0
                except StopRequested:
                    raise
                except Exception as error:
                    self.verification_failures[channel] = self.verification_failures.get(channel, 0) + 1
                    if set(error_metadata(error)["http_statuses"]) & {401, 403, 429}:
                        self.verification_failures[channel] = self.failure_limit
                    batch["error"] = type(error).__name__
                    batch["error_metadata"] = error_metadata(error)
                    self.incomplete(board, "verification", "channel_unavailable", channel=channel,
                                    **error_metadata(error))
                    self.event("verification_unavailable", source=provider.source, code=board["code"],
                               channel=channel, error=type(error).__name__,
                               raw_id=getattr(error, "raw_id", None), **error_metadata(error))
            batches.append(batch)
        verified = verify_sector_bars(board, rows, batches,
            primary_channel=getattr(provider, "channel", f"{provider.source}_official"),
            primary_family=provider.source)
        # An official close is usable for returns even when its OHLC endpoint
        # omitted that date. Preserve unavailable fields as NULL, never copy the
        # close into open/high/low or call one endpoint two independent votes.
        present = {row["trade_date"] for row in rows}
        for batch in batches:
            if batch["independent"] or batch.get("error") or batch["source_family"] != provider.source:
                continue
            missing = [{"trade_date": row["trade_date"], "close": row["close"],
                        "open": None, "high": None, "low": None, "volume": None, "amount": None,
                        "raw_ids": row["raw_ids"]} for row in batch["rows"]
                       if start <= row["trade_date"] <= end and row["trade_date"] not in present]
            if missing:
                peers = [peer for peer in batches if peer is not batch]
                peers.append({**{key: board[key] for key in ("source", "board_type", "code")},
                    "channel": getattr(provider, "channel", f"{provider.source}_official"),
                    "source_family": provider.source, "independent": False, "rows": rows})
                verified.extend(verify_sector_bars(board, missing, peers,
                    primary_channel=batch["channel"], primary_family=provider.source))
                present.update(row["trade_date"] for row in missing)
        conflicts = [row["trade_date"] for row in verified if row["quality"]["close_status"] == "conflict"]
        if conflicts:
            self.incomplete(board, "verification", "close_conflict", dates=conflicts)
        return sorted(verified, key=lambda row: row["trade_date"])

    def collect_extra_catalog(self, provider, codes):
        """A supplemental detail failure must not suppress the main catalog."""
        marker = {"source": provider.source, "board_type": "industry", "code": "*"}
        self.state["current"] = {**marker, "dataset": "catalog_extra"}
        self.event("catalog_extra_started", **marker)
        try:
            boards = self.retry(lambda: provider.extra_catalog(codes))
            self.check_stop()
            self.db.upsert_catalog(boards, utcnow())
            details = {"count": len(boards), "scope": "explicitly_requested_indices"}
            self.db.record_status(marker, "catalog_extra", "SUCCESS", details)
            self.event("catalog_extra_saved", **marker, **details)
        except StopRequested:
            raise
        except Exception as error:
            self.failure(marker, "catalog_extra", error)

    def check_stop(self):
        if self.stop_path.exists():
            raise StopRequested()

    def event(self, kind, **details):
        self.state["updated_at"] = utcnow().isoformat()
        entry = {"at": self.state["updated_at"], "event": kind, **details}
        with (self.data_dir / "events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(entry, ensure_ascii=False, default=str)+"\n")
        write_status(self.data_dir / "status.json", self.state)

    def retry(self, fn):
        for attempt in range(self.attempts):
            self.check_stop()
            try:
                return fn()
            except StopRequested:
                raise
            except Exception as error:
                if set(error_metadata(error)["http_statuses"]) & {401, 403, 429}:
                    raise
                if attempt+1 == self.attempts:
                    raise
                # Bounded, interruptible backoff. The transport also paces requests.
                for _ in range(min(30, 3 * (2**attempt))):
                    self.check_stop()
                    self.sleep(1)

    def failure(self, board, dataset, error, **details):
        # Exception type suffices for DB failures; never log a connection DSN.
        message = str(error) if isinstance(error, BoardProviderError) else type(error).__name__
        item = {"source": board["source"], "board_type": board["board_type"],
                "code": board["code"], "dataset": dataset, "error": message,
                **error_metadata(error), **details}
        self.state["errors"].append(item)
        self.event("failed", **item)
        try:
            self.db.record_status(board, dataset, "FAILED", item)
        except Exception as storage_error:
            item["status_write_error"] = type(storage_error).__name__
            self.event("database_status_failed", **item)
            # Database failures stop the run; network work cannot be committed.
            raise

    def collect_source(self, provider, board_types, start, end, *, codes=None, limit=None,
                       datasets=("catalog", "daily", "members"), refresh=False):
        self.check_stop()
        source = provider.source
        catalog_failures = 0
        for board_type in board_types:
            if "catalog" not in datasets:
                continue
            marker = {"source": source, "board_type": board_type, "code": "*"}
            if catalog_failures >= self.failure_limit:
                self.db.record_status(marker, "catalog", "PARTIAL", {"reason": "catalog_circuit_open"})
                self.incomplete(marker, "catalog", "catalog_circuit_open")
                continue
            self.state["current"] = {**marker, "dataset": "catalog"}
            self.event("catalog_started", **marker)
            try:
                boards = self.retry(lambda: provider.catalog(board_type))
                self.check_stop()
                self.db.upsert_catalog(boards, utcnow())
                coverage = getattr(provider, "catalog_coverage", {})
                coverage = coverage.get(board_type, {}) if isinstance(coverage, dict) else {}
                if coverage.get("complete") is False:
                    self.incomplete(marker, "catalog", "incomplete_catalog", coverage=coverage)
                self.db.record_status(marker, "catalog", "PARTIAL" if coverage.get("complete") is False else "SUCCESS",
                                      {"count": len(boards), "coverage": coverage})
                self.event("catalog_saved", **marker, count=len(boards), coverage=coverage)
                catalog_failures = 0
            except StopRequested:
                raise
            except Exception as error:
                catalog_failures += 1
                if set(error_metadata(error)["http_statuses"]) & {401, 403, 429}:
                    catalog_failures = self.failure_limit
                self.failure(marker, "catalog", error)
        boards = self.db.list_boards(source, board_types)
        if codes:
            boards = [board for board in boards if board["code"] in codes]
            missing = set(codes)-{board["code"] for board in boards}
            if missing:
                raise BoardProviderError("Unknown index codes for selected source/types: "+", ".join(sorted(missing)))
        if limit is not None:
            boards = boards[:limit]
        if not boards:
            self.state["errors"].append({"source": source, "error": "No catalog indices available"})
        streaks = {"daily": 0, "members": 0}
        for board in boards:
            self.check_stop()
            key = {field: board[field] for field in ("source", "board_type", "code")}
            self.state["current"] = key
            self.state["boards"] += 1
            self.event("board_started", **key)
            for dataset in ("daily", "members"):
                if dataset not in datasets:
                    continue
                if dataset == "members" and getattr(provider, "supports_members", True) is False:
                    self.db.record_status(board, dataset, "UNAVAILABLE", {"reason": "complete_member_channel_unavailable"})
                    self.incomplete({**key, "code": "*"}, dataset, "complete_member_channel_unavailable")
                    continue
                if streaks[dataset] >= self.failure_limit:
                    self.db.record_status(board, dataset, "PARTIAL", {"reason": "source_circuit_open; retry next run"})
                    continue
                self.check_stop()
                try:
                    if dataset == "members":
                        members, raw_ids = self.retry(lambda: provider.members(board))
                        self.check_stop()
                        self.db.save_members(board, members, utcnow(), raw_ids)
                        self.state["member_snapshots"] += 1
                        details = {"count": len(members), "history_basis": "observation_time"}
                    else:
                        completed = [] if refresh else self.db.bar_windows(board)
                        latest = None if refresh else self.db.latest_bar_date(board)
                        windows = missing_windows(start, end, completed, latest)
                        row_count, failed_windows, quality_counts = 0, [], Counter()
                        for left, right in windows:
                            try:
                                rows = self.retry(lambda: provider.bars(board, left, right))
                                self.check_stop()
                                if not rows:
                                    raise BoardProviderError("Empty history; no coverage checkpoint advanced")
                            except StopRequested:
                                raise
                            except Exception as error:
                                failed_windows.append({"start": left, "end": right})
                                self.failure(board, dataset, error, start=left, end=right)
                                if set(error_metadata(error)["http_statuses"]) & {401, 403, 429}:
                                    streaks[dataset] = self.failure_limit
                                    break
                                continue
                            # This records a completed source request, NOT independently
                            # verified trading-day coverage. Always overlap from the last
                            # actual bar next run, so a lagging source is still rechecked.
                            rows = self.verify(provider, board, rows, left, right)
                            self.check_stop()
                            self.db.save_bars(board, rows, left, right)
                            quality_counts.update(row["quality"]["close_status"] for row in rows)
                            row_count += len(rows)
                            self.state["bar_rows"] += len(rows)
                            self.event("bars_saved", **key, start=left, end=right, count=len(rows))
                        if failed_windows:
                            streaks[dataset] += 1
                            self.db.record_status(board, dataset, "PARTIAL", {"failed_windows": failed_windows, "rows": row_count})
                            continue
                        details = {"rows": row_count, "requested_end": end, "latest_bar": self.db.latest_bar_date(board),
                                   "close_status_counts": dict(quality_counts),
                                   "coverage_basis": "source_response; no independent trading-calendar verification"}
                    streaks[dataset] = 0
                    self.db.record_status(board, dataset, "SUCCESS", details)
                    self.event("dataset_saved", **key, dataset=dataset, **details)
                except StopRequested:
                    raise
                except Exception as error:
                    streaks[dataset] += 1
                    if set(error_metadata(error)["http_statuses"]) & {401, 403, 429}:
                        streaks[dataset] = self.failure_limit
                    self.failure(board, dataset, error)


@contextmanager
def terminal_state(collector):
    """Publish final error/stop state before releasing the collector file lock."""
    try:
        yield
    except (StopRequested, KeyboardInterrupt):
        collector.state.update(status="STOPPED", finished_at=utcnow().isoformat())
        collector.event("run_stopped")
        raise
    except Exception as error:
        collector.state.update(status="FAILED", finished_at=utcnow().isoformat(), failure=type(error).__name__,
                               **error_metadata(error))
        collector.event("run_failed", error=type(error).__name__)
        raise


def parser():
    result = argparse.ArgumentParser(description="板块指数、日行情和成分股观察快照增量采集")
    result.add_argument("--config", type=Path, default=Path("config.json"))
    sub = result.add_subparsers(dest="command", required=True)
    sub.add_parser("status", help="数据库覆盖和失败统计")
    sub.add_parser("init-db", help="仅创建板块表，不改动股票表")
    collect = sub.add_parser("collect", help="增量更新；重复运行会续采并回查近期行情")
    collect.add_argument("--sources", help="shenwan,eastmoney,ths；未指定使用配置来源")
    collect.add_argument("--types", help="仅选一个来源时可指定类型，逗号分隔")
    collect.add_argument("--codes", help="仅选一个来源时按真实指数代码筛选，逗号分隔")
    collect.add_argument("--start", type=date.fromisoformat)
    collect.add_argument("--end", type=date.fromisoformat)
    collect.add_argument("--limit", type=int, help="每个来源最多处理多少个板块，用于小范围核验")
    collect.add_argument("--datasets", default="catalog,daily,members")
    collect.add_argument("--proxy-mode", choices=["direct", "system"])
    collect.add_argument("--refresh", action="store_true", help="重取指定范围，用于历史修订或补洞")
    return result


def main(argv=None):
    args = parser().parse_args(argv)
    truststore.inject_into_ssl()
    cfg = Config.load(args.config)
    settings = json.loads(args.config.read_text(encoding="utf-8-sig"))
    if settings.get("board_ths_channel", "public") not in {"public", "tushare"}:
        raise ValueError("board_ths_channel must be public or tushare")
    db = BoardDatabase(cfg.database_dsn)
    try:
        return _main_with_database(args, cfg, settings, db)
    finally:
        db.close()


def _main_with_database(args, cfg, settings, db):
    """Execute one command; main owns and always releases the DB connection."""
    data_dir = cfg.data_dir / "sectors"
    data_dir.mkdir(parents=True, exist_ok=True)
    if args.command == "status":
        print(json.dumps(db.summary(), ensure_ascii=False, indent=2, default=str))
        return 0
    if args.command == "init-db":
        db.init_schema()
        print("Sector schema ready")
        return 0
    sources = args.sources.split(",") if args.sources else settings.get("board_sources", ["shenwan", "eastmoney"])
    if (not isinstance(sources, list) or not sources or len(set(sources)) != len(sources)
            or any(source not in DEFAULT_TYPES for source in sources)):
        raise ValueError("board_sources must contain unique shenwan/eastmoney/ths")
    if (args.types or args.codes) and len(sources) != 1:
        raise ValueError("--types/--codes requires exactly one source")
    if args.limit is not None and args.limit < 1:
        raise ValueError("--limit must be positive")
    start = args.start or date.fromisoformat(settings.get("board_start_date", cfg.start_date.isoformat()))
    end = args.end or cfg.publication_cutoff()
    if start > end or end > cfg.publication_cutoff():
        raise ValueError("Date range must end on/before the configured publication cutoff")
    datasets = args.datasets.split(",")
    if not datasets or len(set(datasets)) != len(datasets) or not set(datasets) <= {"catalog", "daily", "members"}:
        raise ValueError("Invalid --datasets")
    types_by_source = {}
    for source in sources:
        board_types = args.types.split(",") if args.types else settings.get("board_types", {}).get(source, DEFAULT_TYPES[source])
        supported = {"industry_l1", "industry_l2", "industry_l3"} if source == "shenwan" else {"industry", "concept", "region"}
        if source == "ths" and settings.get("board_ths_channel", "public") == "public":
            supported = {"industry", "concept"}
        if not board_types or len(set(board_types)) != len(board_types) or not set(board_types) <= supported:
            raise ValueError(f"Invalid types for {source}")
        types_by_source[source] = board_types
    collector = Collector(db, data_dir, attempts=cfg.source_attempts, failure_limit=cfg.consecutive_failure_limit)
    try:
        with FileLock(str(data_dir / "collector.lock"), timeout=0), terminal_state(collector):
            collector.check_stop()
            db.init_schema()
            with db.advisory_lock():
                collector.event("run_started", sources=sources, start=start, end=end)
                if "daily" in datasets:
                    ensure_board_calendar(cfg, data_dir, start, end, collector, settings)
                for source in sources:
                    collector.check_stop()
                    transport = CheckedTransport(data_dir, check_stop=collector.check_stop,
                        delay=max(3, float(settings.get("board_post_request_delay_seconds", 3))),
                        timeout=cfg.request_timeout_seconds,
                        proxy_mode=args.proxy_mode or settings.get("board_http_proxy_mode", cfg.http_proxy_mode))
                    try:
                        if source == "shenwan":
                            from .board_shenwan import ShenwanBoards
                            provider = ShenwanBoards(transport)
                            if settings.get("board_tencent_verification", True):
                                from .board_tencent import TencentShenwanChannel
                                provider.verification_channels = [TencentShenwanChannel(transport)]
                        elif source == "ths" and settings.get("board_ths_channel", "public") == "public":
                            from .board_ths_public import ThsPublicBoards
                            provider = ThsPublicBoards(transport)
                            extras = settings.get("board_ths_extra_industry_codes", [])
                            if extras and "catalog" in datasets and "industry" in types_by_source[source]:
                                collector.collect_extra_catalog(provider, extras)
                        else:
                            provider = {"eastmoney": EastmoneyBoards, "ths": ThsBoards}[source](transport)
                        collector.collect_source(provider, types_by_source[source], start, end,
                            codes=args.codes.split(",") if args.codes else None, limit=args.limit,
                            datasets=datasets, refresh=args.refresh)
                        source_status, source_details = collector.source_status(source)
                        db.record_status({"source": source, "board_type": "*", "code": "*"}, "source",
                                         source_status, source_details)
                    except StopRequested:
                        raise
                    except Exception as error:
                        collector.failure({"source": source, "board_type": "*", "code": "*"}, "source", error)
                    finally:
                        transport.close()
                partial = bool(collector.state["errors"] or collector.state["incomplete"])
                collector.state.update(status="PARTIAL" if partial else "SUCCESS", current=None,
                                       finished_at=utcnow().isoformat())
                collector.event("run_finished")
                print(json.dumps(collector.state, ensure_ascii=False, indent=2, default=str))
                return 2 if partial else 0
    except (StopRequested, KeyboardInterrupt):
        return 130
    except Timeout:
        print("A sector collector is already running")
        return 1
    except Exception as error:
        print(json.dumps(collector.state, ensure_ascii=False, indent=2, default=str))
        return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        # DB/network exceptions may contain DSN or request data: keep CLI safe.
        print(f"Sector collection failed: {type(error).__name__}")
        raise SystemExit(1)
