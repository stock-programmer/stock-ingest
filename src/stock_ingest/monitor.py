"""Read-only view of a background collection, independent of the collector."""
from __future__ import annotations

import argparse
from collections import OrderedDict, deque
from contextlib import ExitStack
from copy import deepcopy
import ctypes
from datetime import date, datetime, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
from urllib.parse import urlsplit

from psycopg.errors import QueryCanceled

from .config import Config
from .runtime import command_selection, configured_price_bases, configured_qfq_policy
from .storage import Database


_overall_cache: dict[tuple, tuple[float, dict]] = {}
_overall_lock = threading.Lock()


def _statistics_error(label: str, error: Exception) -> str:
    reason = "数据库查询超时" if isinstance(error, QueryCanceled) else "数据库读取失败"
    return f"{label}暂不可用：{reason}（{type(error).__name__}），稍后自动重试。"


def _with_last_success(current: dict, previous: dict) -> dict:
    """Keep scoped historical counts without claiming a successful refresh."""
    if current.get("available"):
        return current
    successful = previous if previous.get("available") else previous.get("last_success")
    if successful and successful.get("available"):
        return {**current, "last_success": {
            key: value for key, value in successful.items() if key not in {"qfq", "last_success"}
        }}
    return current


def _read_qfq_overall(db, floor: date, end: date, optional: tuple) -> dict:
    unavailable = {"available": False, "start": str(floor), "end": str(end),
                   "total": None, "visited": None, "verified": None, "pending": None, "percent": None}
    try:
        from .qfq import qfq_progress
        symbols = db.monitor_symbols()
        counts = qfq_progress(db, symbols, floor, end)
        total, verified = counts["symbols_total"], counts["complete_symbols"]
        pending = counts["pending_symbols"]
        visited = counts["visited_count"]
        if (type(total) is not int or total != len(symbols) or type(verified) is not int
                or type(visited) is not int or not 0 <= verified <= visited <= total
                or not isinstance(pending, list) or len(pending) != len(set(pending))
                or not set(pending) <= set(symbols) or verified + len(pending) != total):
            raise ValueError("Invalid forward-adjusted coverage counts")
        result = {**unavailable, **counts, "available": True, "total": total, "visited": visited,
                  "verified": verified, "pending": len(pending),
                  "percent": round(100 * verified / total, 2) if total else None}
        optional_symbols = {symbol for symbol in symbols if symbol[:2] in optional}
        optional_pending = len(optional_symbols.intersection(pending))
        result.update(required_total=total - len(optional_symbols),
                      required_pending=len(pending) - optional_pending,
                      required_verified=verified - len(optional_symbols) + optional_pending,
                      optional_total=len(optional_symbols), optional_pending=optional_pending,
                      optional_verified=len(optional_symbols) - optional_pending)
        return result
    except Exception as error:
        return {**unavailable, "error": _statistics_error("前复权覆盖统计", error)}


def _overall_scope(config: Config, snapshot: dict, pointer: dict, now: datetime) -> tuple[date, date]:
    """Use the collector's trading-date range, never guess holiday sessions."""
    floor = config.start_date
    recorded_end = snapshot.get("date_range", {}).get("end")
    if recorded_end:
        return floor, date.fromisoformat(recorded_end)
    requested = (pointer.get("end_date") or (snapshot.get("daemon") or {}).get("end_date")
                 or str(config.publication_cutoff(now)))
    requested_end = date.fromisoformat(requested)
    cached = _read_json(config.data_dir / "calendar.json")
    start, end = date.fromisoformat(cached["start"]), date.fromisoformat(cached["end"])
    days = [date.fromisoformat(value) for value in cached["trading_dates"]]
    if (start > floor or end < requested_end or start > end or days != sorted(set(days))
            or any(not start <= value <= end for value in days)
            or not isinstance(cached.get("raw_ids"), list) or not cached["raw_ids"]):
        raise ValueError("Trading calendar does not establish the current scope")
    return floor, max(value for value in days if floor <= value <= requested_end)


def _read_overall(root: Path, snapshot: dict, pointer: dict, now: datetime,
                  database_factory=None, cache_seconds: float = 30) -> dict:
    unavailable = {"available": False, "start": None, "end": None,
                   "total": None, "visited": None, "percent": None,
                   "verified": None, "pending": None, "observed_at": now.isoformat()}
    try:
        config = Config.load(root / "config.json")
        price_bases = tuple(configured_price_bases(config))
        qfq_policy = configured_qfq_policy(config)
        if "qfq" in price_bases:
            unavailable.update(price_bases=list(price_bases), qfq={"available": False,
                               "error": "前复权覆盖统计暂不可用：统计日期范围尚未确定。"})
        optional = tuple(sorted(getattr(config, "optional_markets", ())))
        if optional:
            unavailable.update(optional_markets=list(optional), required_total=None, required_verified=None,
                               required_pending=None, optional_total=None, optional_verified=None,
                               optional_pending=None)
        floor, end = _overall_scope(config, snapshot, pointer, now)
        unavailable.update(start=str(floor), end=str(end))
        if end < floor:
            raise ValueError("No applicable trading dates")
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {**unavailable, "error": f"累计统计暂不可用：配置或统计日期范围尚未确定（{type(error).__name__}）。"}
    key = (str(root), config.database_dsn, floor, end, database_factory, optional, price_bases,
           json.dumps(qfq_policy, sort_keys=True))
    with _overall_lock, ExitStack() as cleanup:
        instant = time.monotonic()
        cached = _overall_cache.get(key)
        if cached and instant - cached[0] < cache_seconds:
            return dict(cached[1])
        db = None
        try:
            db = (database_factory or Database)(config.database_dsn)
            close = getattr(db, "close", None)
            if callable(close):
                cleanup.callback(close)
            counts = (db.monitor_progress(floor, end, optional_markets=optional) if optional
                      else db.monitor_progress(floor, end))
            if (any(type(counts.get(field)) is not int or counts[field] < 0
                    for field in ("total", "visited", "verified", "pending"))
                    or counts["verified"] > counts["visited"] or counts["visited"] > counts["total"]
                    or counts["verified"] + counts["pending"] != counts["total"]):
                raise ValueError("Invalid cumulative monitor counts")
            if optional:
                if (any(type(counts.get(field)) is not int or counts[field] < 0
                        for field in ("required_total", "required_verified", "required_pending",
                                      "optional_total", "optional_verified", "optional_pending"))
                        or counts["required_total"] + counts["optional_total"] != counts["total"]
                        or counts["required_verified"] + counts["optional_verified"] != counts["verified"]
                        or counts["required_pending"] + counts["optional_pending"] != counts["pending"]
                        or counts["required_verified"] + counts["required_pending"] != counts["required_total"]
                        or counts["optional_verified"] + counts["optional_pending"] != counts["optional_total"]
                        or sorted(counts.get("optional_markets", [])) != list(optional)):
                    raise ValueError("Invalid optional-market monitor counts")
            overall = {**unavailable, **counts, "available": True,
                       "percent": round(100 * counts["visited"] / counts["total"], 2)
                       if counts["total"] else None}
        except Exception as error:
            # Keep database details (including the connection string) out of
            # the public response. A failed read must never become a fake 100%.
            overall = {**unavailable, "error": _statistics_error("累计统计", error)}
            if "qfq" in price_bases:
                overall["qfq"] = {"available": False, "start": str(floor), "end": str(end),
                                  "error": _statistics_error("前复权覆盖统计", error)}
        # Each reader opens its own transaction. A raw-coverage timeout must
        # not suppress independent forward-adjusted coverage.
        if "qfq" in price_bases and db is not None:
            overall["qfq"] = _read_qfq_overall(db, floor, end, optional)
        previous = cached[1] if cached else {}
        if "qfq" in overall:
            overall["qfq"] = _with_last_success(
                {**overall["qfq"], "observed_at": now.isoformat()}, previous.get("qfq", {}))
        overall = _with_last_success(overall, previous)
        _overall_cache[key] = (time.monotonic(), overall)
        # Date scopes change over time; retain only the current cache for each
        # root/reader to keep this long-running local service bounded.
        for old_key in list(_overall_cache):
            if old_key != key and old_key[0] == key[0] and old_key[4] == key[4]:
                del _overall_cache[old_key]
        return dict(overall)


def _date(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def process_alive(pid: int, started_at: str) -> bool | None:
    """Check liveness and creation time; never send a signal to a Windows PID.

    The runner launches its child immediately after recording started_at. An
    unexpected creation time is inconclusive, rather than evidence of liveness.
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if sys.platform != "win32":
        # PID existence alone cannot establish the identity of this collection.
        return None
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    kernel.QueryFullProcessImageNameW.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                               wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD)]
    handle = kernel.OpenProcess(0x1000 | 0x100000, False, pid)
    if not handle:
        return False if ctypes.get_last_error() == 87 else None
    try:
        wait = kernel.WaitForSingleObject(handle, 0)
        if wait == 0:
            return False
        if wait != 258:
            return None
        created, exited, system, user = (wintypes.FILETIME() for _ in range(4))
        if not kernel.GetProcessTimes(handle, ctypes.byref(created), ctypes.byref(exited),
                                      ctypes.byref(system), ctypes.byref(user)):
            return None
        size = wintypes.DWORD(32768)
        executable = ctypes.create_unicode_buffer(size.value)
        if not kernel.QueryFullProcessImageNameW(handle, 0, executable, ctypes.byref(size)):
            return None
        if Path(executable.value).name.lower() not in {"python.exe", "pythonw.exe", "pypy.exe"}:
            return False
        born = ((created.dwHighDateTime << 32) + created.dwLowDateTime) / 10_000_000 - 11644473600
        try:
            difference = born - _date(started_at).timestamp()
        except (TypeError, ValueError):
            return None
        # Both runner and child should have been created at job start. A later
        # reused PID must not turn an abandoned status file into a live job.
        return True if -5 <= difference <= 30 else None
    finally:
        kernel.CloseHandle(handle)


def _read_json(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return value


def _read_daemon(data_dir: Path, probe, notices: list[str]) -> dict | None:
    """Read guard state independently; a saved status never proves liveness."""
    try:
        recorded = _read_json(data_dir / "daemon-state.json")
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        notices.append(f"暂时无法读取自动守护状态，采集进度仍可正常查看：{error}")
        return {"status": "unknown", "alive": None}
    daemon = {key: recorded.get(key) for key in (
        "status", "daemon_pid", "started_at", "updated_at", "job_dir", "end_date",
        "restart_count", "consecutive_restarts", "next_restart_at", "last_reason", "policy",
    )}
    daemon.update({key: recorded[key] for key in (
        "mode", "next_collection_at", "finished_end_date", "last_scope_status",
        "scope_retry_count", "handled_job", "required_market_result",
        "price_bases", "price_basis_refresh_required", "qfq_policy", "qfq_policy_refresh_required",
    ) if key in recorded})
    daemon["alive"] = None
    pid, started_at = daemon["daemon_pid"], daemon["started_at"]
    if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 and isinstance(started_at, str):
        try:
            _date(started_at)
            daemon["alive"] = probe(pid, started_at)
        except (OSError, ValueError, TypeError):
            pass
    if daemon["status"] in {"watching", "backoff", "cooldown", "waiting_for_process_identity", "idle"}:
        if daemon["alive"] is False:
            notices.append("自动守护进程已退出；当前不会自动重启采集，以下守护信息为最后记录。")
        elif daemon["alive"] is None:
            notices.append("无法确认自动守护进程是否仍在运行；不能仅凭状态记录确认自动重启有效。")
    return daemon


class _LogProgress:
    """Aggregate all completed events, retaining only the 12 visible records.

    Individual qfq events include a report for every historical trading date.
    Keeping all of those decoded reports per HTTP request is unbounded; none of
    them is needed to add the progress counters or establish the latest state.
    """

    def __init__(self):
        self.event_count = self.check_count = self.traversal_count = 0
        self.verified_rows = self.errors = self.warnings = 0
        self.validation_errors = self.symbols_with_errors = self.deferred_errors = 0
        self.started = self.result = self.last = self.latest = None
        self.deferred_symbols = {}
        self.qfq = None
        self.recent = deque(maxlen=12)

    def add(self, event: dict) -> None:
        self.event_count += 1
        kind = event.get("event")
        if kind == "run_started" and self.started is None:
            self.started = event
        elif kind == "run_finished":
            self.result = event
        if kind not in {"security_checked", "security_skipped"}:
            return
        self.traversal_count += 1
        self.latest = event
        if event.get("deferred") and event.get("symbol"):
            self.deferred_symbols[event["symbol"]] = None
        if kind == "security_checked" or event.get("deferred"):
            self.recent.append(event)
        if kind != "security_checked":
            return
        self.check_count += 1
        self.last = event
        self.verified_rows += event.get("verified", 0)
        self.errors += event.get("errors", 0)
        self.warnings += event.get("warnings", 0)
        validation_errors = event.get("validation_errors", event.get("errors", 0))
        self.validation_errors += validation_errors
        self.symbols_with_errors += validation_errors > 0
        if event.get("deferred"):
            self.deferred_errors += validation_errors
        if isinstance(event.get("qfq"), dict):
            if self.qfq is None:
                self.qfq = dict.fromkeys(("verified_rows", "errors", "warnings"), 0)
            for field in self.qfq:
                self.qfq[field] += event["qfq"].get(field, 0)


_LOG_CACHE_LIMIT = 4
_LOG_SAMPLE_BYTES = 4096
_log_cache: OrderedDict[Path, dict] = OrderedDict()
_log_lock = threading.Lock()


def _log_sample(stream, size: int) -> tuple[bytes, bytes]:
    """Bounded guards for truncate/rewrite, including restored timestamps."""
    width = min(size, _LOG_SAMPLE_BYTES)
    stream.seek(0)
    head = stream.read(width)
    stream.seek(size - width)
    return head, stream.read(width)


def _read_log_progress(path: Path) -> tuple[_LogProgress, datetime, int]:
    """Read only newly completed lines from a bounded set of append-only journals.

    File identity catches atomic replacement even at the same size and mtime.
    Size/ctime and bounded head/tail guards also detect ordinary in-place rewrites
    and truncate/regrow. A producer rewriting only the middle while preserving
    every file identity/timestamp is outside the journal's append-only contract.
    No partial line or open file handle is retained in the cache.
    """
    path = path.resolve()
    with _log_lock:
        try:
            with path.open("rb") as stream:
                stat = os.fstat(stream.fileno())
                identity = (stat.st_dev, stat.st_ino, getattr(stat, "st_birthtime_ns", None))
                stamp = (stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
                entry = _log_cache.get(path)
                if entry is not None and (
                        identity != entry["identity"] or stat.st_size < entry["size"]
                        or (stat.st_size == entry["size"] and stamp != entry["stamp"])
                        or _log_sample(stream, entry["size"]) != entry["sample"]):
                    entry = None
                if entry is None:
                    entry = {"identity": identity, "size": -1, "offset": 0,
                             "log": _LogProgress(), "invalid": 0, "partial": False}
                if stamp != entry.get("stamp"):
                    stream.seek(entry["offset"])
                    entry["partial"] = False
                    while stream.tell() < stat.st_size:
                        offset = stream.tell()
                        line = stream.readline(stat.st_size - offset)
                        if not line:
                            raise OSError("Progress log was truncated while reading")
                        if not line.endswith(b"\n"):
                            # Re-read this line only after the file grows. Even
                            # valid JSON is not committed until its newline.
                            entry["partial"] = bool(line.strip())
                            break
                        if line.strip():
                            try:
                                event = json.loads(line.decode("utf-8-sig" if offset == 0 else "utf-8"))
                                if isinstance(event, dict):
                                    entry["log"].add(event)
                                else:
                                    entry["invalid"] += 1
                            except ValueError:
                                entry["invalid"] += 1
                        entry["offset"] = stream.tell()
                    after = os.fstat(stream.fileno())
                    if (after.st_size < stat.st_size
                            or (after.st_size == stat.st_size
                                and (after.st_mtime_ns, after.st_ctime_ns)
                                != (stat.st_mtime_ns, stat.st_ctime_ns))):
                        raise OSError("Progress log was rewritten while reading")
                    entry.update(size=stat.st_size, stamp=stamp,
                                 sample=_log_sample(stream, stat.st_size))
                _log_cache[path] = entry
                _log_cache.move_to_end(path)
                while len(_log_cache) > _LOG_CACHE_LIMIT:
                    _log_cache.popitem(last=False)
                # Future appends must not mutate a response being serialized by
                # another thread, or an older response retained by a caller.
                return (deepcopy(entry["log"]), datetime.fromtimestamp(stat.st_mtime, timezone.utc),
                        entry["invalid"] + int(entry["partial"]))
        except BaseException:
            # A failed partial read cannot later be replayed over half-applied
            # counters, including malformed event fields or interruption.
            # Inaccessible files must not appear freshly read either.
            _log_cache.pop(path, None)
            raise


def read_snapshot(root: Path, *, now: datetime | None = None,
                  process_probe=None, stale_after: float = 120,
                  database_factory=None, cache_seconds: float = 30) -> dict:
    root = Path(root).resolve()
    now = now or datetime.now(timezone.utc)
    probe = process_probe or process_alive
    notices = []
    snapshot = {"state": "unavailable", "recorded_status": None,
                "observed_at": now.isoformat(), "started_at": None,
                "updated_at": None, "age_seconds": None,
                "status_age_seconds": None, "log_updated_at": None,
                "processes": {"collector": None, "supervisor": None},
                "progress": {}, "recent": [], "notices": notices, "daemon": None,
                "selection": "unknown"}
    pointer = {}
    try:
        config_path = root / "config.json"
        data_dir = (root / (_read_json(config_path).get("data_dir", "data")
                            if config_path.exists() else "data")).resolve()
        snapshot["daemon"] = _read_daemon(data_dir, probe, notices)
        pointer = _read_json(data_dir / "current-collection.json")
        job = Path(pointer["job_dir"])
        job = (root / job).resolve()
        if not job.is_relative_to(data_dir):
            raise ValueError("任务目录不在配置的数据目录中")
        state = _read_json(job / "status.json")
        log = _LogProgress()
        log_updated_at = None
        try:
            log_path = job / "progress.jsonl"
            # Keep log freshness separate from the runner's status timestamp.
            # The collector can continue writing after the runner exits.
            log, log_updated_at, invalid = _read_log_progress(log_path)
            if invalid:
                notices.append(f"日志中有 {invalid} 行尚未完整写入或无法解析；本轮统计可能不完整，下次刷新会重读。")
        except OSError:
            notices.append("暂时无法读取逐股日志；本轮计数可能尚不可用。")
        started = log.started or {}
        result = state.get("result") or log.result or {}
        last = log.last if log.last is not None else state.get("last_progress", {})
        if last.get("event") == "security_skipped":
            last = {}
        latest = log.latest if log.latest is not None else last
        total = int(state.get("total_symbols") or started.get("symbols") or latest.get("total") or 0)
        processed = result.get("processed", log.check_count)
        position = int(latest.get("position", 0))
        skipped = result.get("skipped", max(0, position - processed))
        if result and "processed" in result:
            position = processed + skipped
        progress = {
            "position": position, "total": total,
            "percent": round(100 * position / total, 2) if total else None,
            "processed": processed, "skipped": skipped,
            "verified_rows": result.get("verified_rows", log.verified_rows),
            "errors": result.get("errors", log.errors),
            "warnings": result.get("warnings", log.warnings),
            "symbols_with_errors": log.symbols_with_errors,
            "last_symbol": last.get("symbol"),
            "deferred_symbols": result.get("deferred_symbols", list(log.deferred_symbols)),
            "deferred_errors": result.get("deferred_errors", log.deferred_errors),
        }
        progress["validation_errors"] = (result["errors"] + progress["deferred_errors"] if "errors" in result
                                         else log.validation_errors)
        if isinstance(result.get("qfq"), dict):
            progress["qfq"] = result["qfq"]
        elif log.qfq is not None:
            progress["qfq"] = log.qfq
        if position and not log.check_count and not log.traversal_count:
            for key in ("processed", "skipped", "verified_rows", "errors", "warnings"):
                if key not in result:
                    progress[key] = None
            progress["symbols_with_errors"] = None
        recorded = state.get("status", "unknown")
        updated_at = state.get("updated_at")
        status_age = max(0, (now - _date(updated_at)).total_seconds()) if updated_at else None
        age = (max(0, (now - log_updated_at).total_seconds())
               if log.event_count and log_updated_at is not None else status_age)
        processes = {
            role: probe(state.get(f"{role}_pid"), state.get("started_at"))
            if state.get(f"{role}_pid") else None
            for role in ("collector", "supervisor")
        }
        effective = result.get("status") or recorded
        if effective in {"running", "starting", "supervisor_failed"}:
            if processes["collector"] is False:
                effective = "failed" if effective == "supervisor_failed" else "stopped"
                notices.append("采集进程已退出，状态文件尚未正常收尾；已有进度保留。")
            elif processes["collector"] is True:
                effective = "stalled" if age is not None and age > stale_after else "running"
                if effective == "stalled":
                    notices.append("进程仍存在，但近期没有新进度；可能正在等待网络、重试或处理数据，不能据此判定卡死。")
            elif recorded == "starting" and processes["supervisor"] is True:
                effective = "starting"
            else:
                effective = "unknown"
                notices.append("无法确认采集进程身份或存活状态；仅凭状态文件不能判断采集是否仍在运行。")
            if processes["collector"] is True and processes["supervisor"] is False:
                notices.append("采集进程仍在运行，但后台状态记录进程已退出；以下进度继续从采集日志读取。")
        elif effective == "interrupted":
            effective = "stopped"
        elif effective not in {"completed", "incomplete", "failed"}:
            effective = "unknown"
        if recorded == "supervisor_failed":
            notices.append("后台状态记录器发生异常；该记录本身不能证明采集进程已经退出。")
        if state.get("status_write_failures"):
            notices.append("后台状态记录器曾写入失败；当前进度优先读取采集日志。")
        if result.get("industry_pending") or started.get("industry_pending"):
            notices.append("本轮存在未完成的行业映射；日线采集进度不能代表整体核验完成。")
        snapshot.update(
            state=effective, recorded_status=recorded, started_at=state.get("started_at"),
            updated_at=updated_at, age_seconds=round(age, 1) if age is not None else None,
            status_age_seconds=round(status_age, 1) if status_age is not None else None,
            log_updated_at=log_updated_at.isoformat() if log_updated_at else None,
            processes=processes, progress=progress,
            recent=list(reversed(log.recent)),
            run_id=state.get("run_id"), job_dir=str(job),
            date_range={"start": started.get("start") or last.get("start"),
                        "end": started.get("end") or last.get("end")},
        )
        command = state.get("command", [])
        selection = started.get("selection")
        if selection not in {"all", "subset"}:
            selection = "subset" if command_selection(command)[0] else "all" if command else "unknown"
        snapshot["selection"] = selection
        snapshot["price_bases"] = (result.get("price_bases") or started.get("price_bases")
                                   or state.get("price_bases") or ["unadjusted"])
        snapshot["qfq_policy"] = result.get("qfq_policy", started.get("qfq_policy", state.get("qfq_policy")))
        if state.get("error"):
            notices.append(str(state["error"]))
    except (OSError, ValueError, KeyError, TypeError) as error:
        snapshot["error"] = f"暂时无法读取采集状态：{error}"
        notices.append(snapshot["error"])
    snapshot["overall"] = _read_overall(root, snapshot, pointer, now, database_factory, cache_seconds)
    if not snapshot["overall"]["available"]:
        notices.append(snapshot["overall"]["error"])
    elif snapshot["selection"] == "unknown":
        total = snapshot["progress"].get("total", 0)
        if total:
            snapshot["selection"] = "subset" if total < snapshot["overall"]["total"] else "all"
    qfq = snapshot["overall"].get("qfq")
    if qfq is not None:
        if not qfq.get("available"):
            notices.append(qfq["error"])
        if "qfq" not in snapshot.get("price_bases", []):
            notices.append("当前显示的是旧的不复权任务；前复权补采尚未完成，原始行情进度不能代表前复权覆盖。")
    return snapshot


class _StatusCache:
    """Single flight starts before log parsing, not only before SQL statistics.

    Slow or abandoned requests keep at most one reader alive. Other requests
    receive 503 immediately so the page marks its prior snapshot stale instead
    of creating another expensive reader or queuing an unbounded worker list.
    """

    def __init__(self, root: Path, stale_after: float, cache_seconds: float = 3):
        self.root, self.stale_after, self.cache_seconds = root, stale_after, cache_seconds
        self._lock = threading.Lock()
        self._response = None
        self._completed_at = 0.0

    def get(self) -> tuple[dict, int]:
        if not self._lock.acquire(blocking=False):
            return {"error": "状态快照正在更新，请稍后重试。", "stale": True}, 503
        try:
            age = time.monotonic() - self._completed_at
            if self._response is not None and age < self.cache_seconds:
                payload, status = self._response
                return {**payload, "snapshot_cached": True, "snapshot_age_seconds": round(age, 3)}, status
            try:
                payload = read_snapshot(self.root, stale_after=self.stale_after)
                status = 503 if payload.get("error") else 200
                if status != 200:
                    payload = {**payload, "stale": True}
            except Exception as error:
                # Never expose exception strings containing local DSNs/secrets,
                # and never replace a failed refresh with a fresh-looking success.
                payload = {"error": f"状态读取失败（{type(error).__name__}），请稍后重试。", "stale": True}
                status = 503
            self._completed_at = time.monotonic()
            self._response = payload, status
            return {**payload, "snapshot_cached": False, "snapshot_age_seconds": 0}, status
        finally:
            self._lock.release()


class _MonitorHTTPServer(ThreadingHTTPServer):
    # Windows SO_REUSEADDR permits a second listener on the same address.
    # Scheduled restarts must fail to bind instead of serving mixed versions.
    allow_reuse_address = sys.platform != "win32"

    def server_bind(self):
        if sys.platform == "win32":
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def make_server(root: Path, port: int = 8765, stale_after: float = 120):
    root = Path(root).resolve()
    # Match the launcher without returning an absolute path to HTTP clients.
    root_id = sha256(str(root).rstrip("\\/").lower().encode("utf-8")).hexdigest()
    page = Path(__file__).with_name("monitor.html").read_bytes()
    snapshots = _StatusCache(root, stale_after)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            route = urlsplit(self.path).path
            if route == "/":
                body, content_type, status = page, "text/html; charset=utf-8", 200
            elif route in {"/api/status", "/api/health"}:
                data, status = (snapshots.get() if route == "/api/status" else
                                ({"service": "stock-ingest-monitor", "root_id": root_id, "read_only": True}, 200))
                body = json.dumps(data, ensure_ascii=False).encode("utf-8")
                content_type = "application/json; charset=utf-8"
            else:
                body, content_type, status = b"Not found", "text/plain", 404
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
            self.send_header("Content-Length", str(len(body)))
            if status == 503:
                self.send_header("Retry-After", "3")
            try:
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                # Browser timeouts do not invalidate the shared completed read.
                pass

        def log_message(self, *args):
            pass

    return _MonitorHTTPServer(("127.0.0.1", port), Handler)


def main(argv=None):
    parser = argparse.ArgumentParser(description="只读采集状态看板，仅监听本机")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--stale-after", type=float, default=120,
                        help="多少秒无事件后提示近期无进度；不会停止或重启采集")
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535 or args.stale_after <= 0:
        parser.error("port 必须在 0–65535 之间，stale-after 必须大于 0")
    with make_server(args.root, args.port, args.stale_after) as server:
        print(f"http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
