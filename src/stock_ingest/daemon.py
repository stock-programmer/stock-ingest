"""Persistent watchdog for a fixed scope or daily published-data increments."""
from __future__ import annotations

import argparse
import ctypes
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

from filelock import FileLock, Timeout

from .config import Config
from .runtime import (StatusWriter, command_selection, configured_price_bases, configured_qfq_policy,
                      load_state, now, write_symbols_file)


@dataclass(frozen=True)
class Policy:
    restart_delays: tuple[float, ...] = (10, 30, 60, 120, 300)
    burst_limit: int = 5
    cooldown_seconds: float = 900
    stable_reset_seconds: float = 600
    poll_seconds: float = 2
    scope_retry_limit: int = 2

    def __post_init__(self):
        values = (*self.restart_delays, self.cooldown_seconds,
                  self.stable_reset_seconds, self.poll_seconds)
        if (not self.restart_delays or any(isinstance(v, bool) or not isinstance(v, (int, float))
                or not math.isfinite(v) or v <= 0 for v in values)
                or isinstance(self.burst_limit, bool) or not isinstance(self.burst_limit, int)
                or self.burst_limit < 1
                or isinstance(self.scope_retry_limit, bool) or not isinstance(self.scope_retry_limit, int)
                or self.scope_retry_limit < 0):
            raise ValueError("Invalid supervision policy: positive finite times and integer burst_limit required")

    @classmethod
    def from_dict(cls, data: dict) -> "Policy":
        data = dict(data)
        if "restart_delays" in data:
            data["restart_delays"] = tuple(data["restart_delays"])
        return cls(**data)


@dataclass(frozen=True)
class Decision:
    action: str
    reason: str
    retry_after_seconds: float = 0


def _delay(value) -> float:
    try:
        value = float(value or 0)
        return value if math.isfinite(value) and value > 0 else 0
    except (ValueError, TypeError):
        return 0


def _legacy_retry_after(value) -> float:
    seconds = _delay(value)
    if seconds or not value:
        return seconds
    try:
        instant = parsedate_to_datetime(str(value))
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=timezone.utc)
        return max(0, instant.timestamp() - time.time())
    except (TypeError, ValueError, OverflowError):
        return 0


def decide_restart(state: dict, events: list[dict], exit_code: int | None) -> Decision:
    result = next((e for e in reversed(events) if e.get("event") == "run_finished"), None)
    result = result or state.get("result")
    terminal = next((e for e in reversed(events) if e.get("event") in {"error", "interrupted"}), {})
    if exit_code in {130, -1073741510, 3221225786} or terminal.get("event") == "interrupted" or terminal.get("stop_reason") == "user_interrupted":
        return Decision("stopped", "user_interrupted")
    if result:
        # A crash after successfully publishing a final report needs no repeat.
        if result.get("status") == "completed":
            return Decision("completed", "collection_completed")
        if result.get("restartable") is True:
            return Decision("restart", result.get("stop_reason", "recoverable_source_failure"),
                            _delay(result.get("retry_after_seconds")))
        if result.get("restartable") is False:
            reason = result.get("stop_reason", "validation_pending")
            return Decision("blocked" if reason in {"source_access_denied", "configuration_error"}
                            else "needs_review", reason)
        # Older in-flight collectors predate the explicit restart contract.
        failures = [a for e in events for f in e.get("failure_details", []) for a in f.get("attempts", [])]
        retry_after = max((_legacy_retry_after(a.get("retry_after")) for a in failures), default=0)
        if any(a.get("http_status") in {401, 403} or "403 Client Error" in a.get("error", "")
               for a in failures):
            return Decision("blocked", "source_access_denied")
        if failures and all(a.get("retryable") is False or any(marker in a.get("error", "")
                for marker in ("ProviderError:", "ValueError:", "TypeError:")) for a in failures):
            return Decision("needs_review", "permanent_source_failures")
        if result.get("stopped_reason") or result.get("unprocessed", 0):
            return Decision("restart", "legacy_incomplete_collection", retry_after)
        if any(a.get("retryable") or a.get("http_status") == 429 or any(t in a.get("error", "").lower()
               for t in ("timeout", "timed out", "connection", "429")) for a in failures):
            return Decision("restart", "legacy_transport_failure", retry_after)
        return Decision("needs_review", "validation_pending")
    if terminal.get("restartable") is False:
        return Decision("blocked", terminal.get("stop_reason", "non_retryable_error"))
    if any(e.get("event") == "no_trading_sessions" for e in events) and exit_code == 0:
        return Decision("completed", "no_trading_sessions")
    if "Another collector holds" in terminal.get("message", ""):
        return Decision("blocked", "collector_lock_conflict")
    return Decision("restart", terminal.get("stop_reason", "collector_crashed"),
                    _delay(terminal.get("retry_after_seconds")))


def backoff_delay(policy: Policy, consecutive: int, retry_after: float = 0) -> tuple[float, bool]:
    if not isinstance(consecutive, int) or isinstance(consecutive, bool) or consecutive < 1:
        raise ValueError("consecutive restart count must be positive")
    cooldown = consecutive > policy.burst_limit
    delay = policy.cooldown_seconds if cooldown else policy.restart_delays[min(consecutive - 1, len(policy.restart_delays) - 1)]
    return max(delay, _delay(retry_after)), cooldown


def _started_before_boot(started_at: str | None, wall_time: float, uptime_ms: int) -> bool:
    """Use only dates clearly before a conservative Windows boot estimate.

    GetTickCount64 includes sleep, so ordinary suspend/resume does not create a
    new boundary. Five minutes tolerate sampling delay and modest clock changes.
    Large wall-clock corrections cannot be excluded; the collector lock remains
    the final concurrency guard. Fast Startup may retain an older kernel uptime,
    in which case this helper intentionally proves nothing about old user PIDs.
    """
    if (isinstance(uptime_ms, bool) or not isinstance(uptime_ms, int) or uptime_ms <= 0
            or not math.isfinite(wall_time)):
        return False
    try:
        started = datetime.fromisoformat(started_at)
        if started.tzinfo is None:
            return False
        boot_lower_bound = wall_time - uptime_ms / 1000 - 300
        return boot_lower_bound > 0 and started.timestamp() < boot_lower_bound
    except (TypeError, ValueError, OverflowError):
        return False


def tracked_process_alive(pid: int | None, started_at: str | None) -> bool | None:
    """Check the recorded process identity, treating a reused PID as absent."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if sys.platform != "win32":
        return None
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    try:
        kernel.GetTickCount64.argtypes = []
        kernel.GetTickCount64.restype = ctypes.c_ulonglong
        before = time.time()
        uptime_ms = kernel.GetTickCount64()
        after = time.time()
        # A clock adjustment or long pause during sampling makes this estimate
        # uncertain. Fall through to the normal handle/creation-time checks.
        if 0 <= after - before <= 1 and _started_before_boot(started_at, before, uptime_ms):
            return False
    except (AttributeError, OSError):
        pass
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.OpenProcess(0x1000 | 0x100000, False, pid)
    if not handle:
        return False if ctypes.get_last_error() == 87 else None
    try:
        result = kernel.WaitForSingleObject(handle, 0)
        if result == 0:
            return False
        if result != 258:
            return None
        times = [wintypes.FILETIME() for _ in range(4)]
        if not kernel.GetProcessTimes(handle, *(ctypes.byref(v) for v in times)):
            return None
        created = (times[0].dwHighDateTime << 32 | times[0].dwLowDateTime) / 10_000_000 - 11644473600
        try:
            difference = created - datetime.fromisoformat(started_at).timestamp()
        except (TypeError, ValueError):
            return None
        return -5 <= difference <= 30
    finally:
        kernel.CloseHandle(handle)


def read_json(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def tail_events(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open("rb") as stream:
        size = stream.seek(0, 2)
        start = max(0, size - 262144)
        stream.seek(start)
        if start:
            stream.readline()
        lines = stream.read().splitlines(keepends=True)
    events = []
    for line in lines:
        if not line.endswith(b"\n"):
            continue
        try:
            event = json.loads(line)
            if isinstance(event, dict):
                events.append(event)
        except (ValueError, UnicodeDecodeError):
            pass
    return events


def job_events(path: Path) -> list[dict]:
    """Read the whole event journal once at termination, including early failures."""
    events = []
    try:
        with path.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n"):
                    continue
                try:
                    event = json.loads(line)
                    if isinstance(event, dict):
                        events.append(event)
                except (ValueError, UnicodeError):
                    continue
    except FileNotFoundError:
        pass
    return events


def retry_selection(state: dict, events: list[dict]) -> list[str] | None:
    """None means unknown; [] means there is no safe automatic retry target.

    Reconstruct old runners from their complete journals. Never broaden a
    completed mixed-failure run to all pending data because one request failed.
    """
    result = next((e for e in reversed(events) if e.get("event") == "run_finished"), None)
    result = result or state.get("result")
    if not result:
        return None  # Crashed workers resume existing checkpoints after backoff.
    if "retry_symbols" in result:
        selected = result["retry_symbols"]
        if (not isinstance(selected, list) or any(not isinstance(s, str)
                or not re.fullmatch(r"(?:sh|sz|bj)\.\d{6}", s) for s in selected)):
            return None
        return list(dict.fromkeys(selected))
    checks = [e for e in events if e.get("event") == "security_checked"]
    if ("processed" in result and (len(checks) != result["processed"]
            or len({e.get("symbol") for e in checks}) != len(checks))):
        return None  # Missing journal evidence cannot prove a safe retry scope.
    selected = []
    for event in checks:
        failures = event.get("failure_details", [])
        final = [f.get("attempts", [])[-1] if f.get("attempts") else {} for f in failures]
        def transient(attempt):
            if "retryable" in attempt:
                return attempt["retryable"] is True
            return (attempt.get("http_status") == 429 or any(word in attempt.get("error", "").lower()
                    for word in ("timeout", "timed out", "connection")))
        if final and all(transient(a) for a in final):
            selected.append(event["symbol"])
    if result.get("unprocessed", 0):
        started = next((e for e in events if e.get("event") == "run_started"), {})
        symbols = result.get("symbols_requested") or started.get("symbols_requested")
        if (not isinstance(symbols, list) or len(symbols) != len(set(symbols))
                or len(symbols) != result.get("processed", 0) + result.get("skipped", 0)
                                  + result.get("unprocessed", 0)):
            return None  # Cannot identify the unvisited suffix of a legacy job.
        visited = result.get("processed", 0) + result.get("skipped", 0)
        selected.extend(symbols[visited:])
    return list(dict.fromkeys(selected))


def _optional_symbol(symbol, markets) -> bool:
    return (isinstance(symbol, str) and re.fullmatch(r"(?:sh|sz|bj)\.\d{6}", symbol) is not None
            and symbol[:2] in markets)


def _required_report(result: dict, events: list[dict], markets) -> tuple[dict, list[dict], bool]:
    """Apply current scope policy to a copy; never rewrite historical evidence.

    Old workers count all validation errors together. Only a complete journal
    whose per-security counts reconcile can reduce that aggregate safely.
    """
    if not markets or not result:
        return result, events, False
    report = dict(result)
    checks = [event for event in events if event.get("event") == "security_checked"]
    complete = (isinstance(result.get("processed"), int) and len(checks) == result["processed"]
                and len({event.get("symbol") for event in checks}) == len(checks)
                and all(isinstance(event.get("errors"), int) and event["errors"] >= 0 for event in checks))
    current_schema = "validation_errors" in result and "deferred_errors" in result
    reconciled = complete and sum(event["errors"] for event in checks) == result.get("errors")
    deferred = {symbol for symbol in result.get("deferred_symbols", []) if _optional_symbol(symbol, markets)}
    required_events = []
    for event in events:
        if event.get("event") == "security_checked" and _optional_symbol(event.get("symbol"), markets):
            if event.get("errors") or event.get("deferred"):
                deferred.add(event["symbol"])
            event = {**event, "errors": 0}
        required_events.append(event)
    if reconciled and not current_schema:
        report["errors"] = sum(event["errors"] for event in required_events
                               if event.get("event") == "security_checked")
    for key in ("retry_symbols", "review_symbols"):
        if isinstance(result.get(key), list):
            deferred.update(symbol for symbol in result[key] if _optional_symbol(symbol, markets))
            report[key] = [symbol for symbol in result[key] if not _optional_symbol(symbol, markets)]
    if isinstance(result.get("industry_pending"), dict):
        deferred.update(symbol for symbol in result["industry_pending"] if _optional_symbol(symbol, markets))
        report["industry_pending"] = {symbol: value for symbol, value in result["industry_pending"].items()
                                      if not _optional_symbol(symbol, markets)}
    if complete and not isinstance(result.get("review_symbols"), list):
        permanent = [(event.get("symbol"), failure.get("attempts", [])[-1]) for event in checks
                     for failure in event.get("failure_details", []) if failure.get("attempts")
                     and failure["attempts"][-1].get("retryable") is False]
        if len(permanent) == result.get("permanent_source_failures"):
            report["permanent_source_failures"] = sum(not _optional_symbol(symbol, markets)
                                                       for symbol, _ in permanent)
    if result.get("unprocessed"):
        started = next((event for event in events if event.get("event") == "run_started"), {})
        selected = result.get("symbols_requested") or started.get("symbols_requested")
        visited = result.get("processed", 0) + result.get("skipped", 0)
        if (isinstance(selected, list) and len(selected) == len(set(selected))
                and len(selected) == visited + result["unprocessed"]):
            remaining = selected[visited:]
            deferred.update(symbol for symbol in remaining if _optional_symbol(symbol, markets))
            report["unprocessed"] = sum(not _optional_symbol(symbol, markets) for symbol in remaining)
    report["deferred_symbols"] = sorted(deferred)
    return report, required_events, current_schema or reconciled


def _global_source_stop(result: dict, events: list[dict]) -> bool:
    protected = {"source_access_denied", "source_rate_limited", "source_retry_after",
                 "configuration_error", "collector_lock_conflict", "user_interrupted"}
    if result.get("stop_reason") in protected or result.get("stopped_reason") in protected:
        return True
    if any(event.get("event") in {"error", "interrupted"} for event in events):
        return True
    return any(
        attempt.get("stop_reason") in {"configuration_error", "collector_lock_conflict", "user_interrupted"}
        or (not (failure.get("price_basis") in {"qfq", "unadjusted"} and failure.get("failure_scope") == "source")
            and (attempt.get("http_status") in {401, 403, 429} or attempt.get("retry_after")
                 or attempt.get("stop_reason") in protected
                 or "403 Client Error" in attempt.get("error", "")))
        for event in events for failure in event.get("failure_details", [])
        for attempt in failure.get("attempts", []))


class Daemon:
    def __init__(self, config: Config, end: date | None, policy: Policy, *, process_probe=None,
                 launcher=None, clock=None, reconcile=True, config_path: Path | None = None,
                 follow_latest: bool = False):
        if (end is None) != follow_latest:
            raise ValueError("Choose exactly one fixed end date or follow_latest")
        self.config, self.policy, self.follow_latest = config, policy, follow_latest
        self.clock = clock or time.time
        self.end = config.publication_cutoff(self.instant()) if follow_latest else end
        self.config_path = (config_path or config.root / "config.json").resolve()
        self.data = config.data_dir
        self.data.mkdir(parents=True, exist_ok=True)
        self.writer = StatusWriter(self.data / "daemon-state.json")
        self.pointer_writer = StatusWriter(self.data / "current-collection.json")
        self.probe = process_probe or tracked_process_alive
        self.launcher = launcher or self._launch
        self.reconcile = reconcile
        self.child = None
        self.state = {"status": "watching", "daemon_pid": os.getpid(), "started_at": now(),
                      "mode": "daily" if follow_latest else "fixed", "end_date": str(self.end),
                      "restart_count": 0, "consecutive_restarts": 0,
                      "scope_retry_end": None, "scope_retry_count": 0,
                      "scope_has_review": False, "retry_symbols": None,
                      "last_retry_symbols": None, "scope_full_run_seen": False,
                      "retry_recovery_version": 1,
                      "optional_markets": list(getattr(config, "optional_markets", [])),
                      "price_bases": configured_price_bases(config),
                      "price_basis_refresh_required": False,
                      "qfq_policy": configured_qfq_policy(config),
                      "qfq_policy_refresh_required": False,
                      "policy_refresh_required": False,
                      "next_restart_at": None, "next_collection_at": None,
                      "last_reason": "starting", "policy": asdict(policy)}
        previous = load_state(self.data / "daemon-state.json")
        if previous:
            if follow_latest or previous.get("end_date") == str(end):
                for key in ("status", "job_dir", "restart_count", "consecutive_restarts",
                            "next_restart_at", "last_reason", "handled_job", "cooldown_pending",
                            "finished_end_date", "last_scope_status", "active_end_date",
                            "scope_retry_end", "scope_retry_count", "scope_has_review",
                            "retry_symbols", "last_retry_symbols", "scope_full_run_seen", "policy_refresh_required",
                            "price_basis_refresh_required", "qfq_policy_refresh_required"):
                    if key in previous:
                        self.state[key] = previous[key]
                if follow_latest and self.state["status"] in {"completed", "needs_review"}:
                    self.state.update(status="idle", last_scope_status=previous["status"],
                                      finished_end_date=previous.get("end_date"))
                old_optional, new_optional = set(previous.get("optional_markets", [])), set(self.state["optional_markets"])
                if old_optional != new_optional:
                    self.state["handled_job"] = None
                    if (self.state["status"] not in {"blocked", "stopped"}
                            and (self.state["status"] == "needs_review"
                                 or self.state.get("last_scope_status") == "needs_review")):
                        # Reinterpret the saved full report before deciding
                        # that a newly optional market still blocks this scope.
                        self.state.update(finished_end_date=None, status="watching")
                removed = old_optional - new_optional
                basis_changed = set(previous.get("price_bases", ["unadjusted"])) != set(self.state["price_bases"])
                if basis_changed:
                    self.state["price_basis_refresh_required"] = True
                qfq_policy_changed = previous.get("qfq_policy") != self.state["qfq_policy"]
                if qfq_policy_changed:
                    self.state["qfq_policy_refresh_required"] = True
                if removed or basis_changed or qfq_policy_changed:
                    # A completion under a wider exemption cannot certify the
                    # stricter scope. Adopt a live worker first, then perform a
                    # fresh full pass using database checkpoints after it exits.
                    self.state.update(policy_refresh_required=True, finished_end_date=None,
                                      handled_job=None, next_restart_at=None)
                    if self.state["status"] in {"idle", "completed", "needs_review"}:
                        self.state["status"] = "watching"
                if previous.get("retry_recovery_version", 0) < 1:
                    self.restore_recoverable_scope(previous)

    def restore_recoverable_scope(self, previous: dict):
        """Reconsider old exhausted retries only when the saved job proves it is safe.

        Old daily idle ticks overwrote the original retry-limit reason. Read the
        original report instead; never infer recoverability from a counter alone.
        The normal tick still adopts live workers and checks the collector lock.
        """
        if (not self.policy.scope_retry_limit
                or self.state["status"] in {"blocked", "stopped"}
                or not (previous.get("status") == "needs_review"
                        or previous.get("last_scope_status") == "needs_review")
                or not previous.get("job_dir")):
            return
        try:
            job = Path(previous["job_dir"]).resolve()
            if not job.is_relative_to(self.data.resolve()):
                return
            job_state = load_state(job / "status.json") or {}
            events = job_events(job / "progress.jsonl")
            decision = decide_restart(job_state, events, job_state.get("exit_code"))
            targets = retry_selection(job_state, events)
            if decision.action != "restart" or not targets:
                return
        except (OSError, ValueError, KeyError, TypeError):
            return  # Missing evidence must not reopen a completed/review scope.
        self.state.update(status="watching", finished_end_date=None, handled_job=None,
                          next_collection_at=None, last_scope_status=None,
                          last_reason="recoverable_scope_restored")

    def instant(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), timezone.utc)

    def next_collection_at(self) -> str:
        local = self.instant().astimezone(timezone(timedelta(hours=8)))
        publication = local.replace(hour=self.config.source_publication_hour_shanghai,
                                    minute=0, second=0, microsecond=0)
        if publication <= local:
            publication += timedelta(days=1)
        if publication.date() < self.config.start_date:
            publication = publication.replace(year=self.config.start_date.year,
                month=self.config.start_date.month, day=self.config.start_date.day)
        return publication.isoformat()

    def finish_scope(self, decision: Decision, job: str, requested_end: str | None) -> bool:
        fields = {"status": decision.action, "last_reason": decision.reason,
                  "next_restart_at": None, "handled_job": job, "next_collection_at": None,
                  "retry_symbols": None}
        if self.follow_latest and decision.action in {"completed", "needs_review"}:
            # The CLI report may end at Friday while the requested scope is a
            # Sunday/holiday. Remember the requested date to avoid rerunning it.
            fields.update(status="idle", finished_end_date=requested_end,
                          last_scope_status=decision.action,
                          next_collection_at=self.next_collection_at())
        self.save(**fields)
        self.log("scope_finished", action=decision.action, reason=decision.reason,
                 requested_end_date=requested_end)
        return self.follow_latest and fields["status"] == "idle"

    def requested_end(self, pointer: dict, job_state: dict) -> str | None:
        command = job_state.get("command", [])
        value = pointer.get("end_date")
        if "--end" in command:
            value = command[command.index("--end") + 1]
        if value is not None:
            return str(date.fromisoformat(value))
        # Old runners may predate persisted scope metadata. In daily mode this
        # cannot prove the newest scope completed; a fresh run will use DB checkpoints.
        return None if self.follow_latest else str(self.end)

    def log(self, event: str, **fields):
        try:
            with (self.data / "daemon.log").open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"time": now(), "event": event, **fields}, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def save(self, **fields):
        self.state.update(fields)
        self.writer.save(self.state)

    def _launch(self, job: Path):
        python = Path(sys.executable)
        if python.name.lower() == "pythonw.exe":
            python = python.with_name("python.exe")
        command = [str(python), "-u", str(self.config.root / "scripts" / "run_collection.py"),
                   "--config", str(self.config_path), "--job-dir", str(job), "--end", str(self.end)]
        if self.follow_latest:
            command.append("--sync-metadata")
        selected = self.state.get("retry_symbols")
        if selected is not None:
            if not selected:
                raise ValueError("An empty retry scope must not launch a full collection")
            job.mkdir(parents=True, exist_ok=False)
            symbols_file = job / "symbols.json"
            write_symbols_file(symbols_file, selected)
            command.extend(["--symbols-file", str(symbols_file.resolve())])
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        with (self.data / "daemon-launcher.log").open("ab", buffering=0) as stream:
            self.child = subprocess.Popen(command, cwd=self.config.root, stdout=stream,
                                          stderr=stream, creationflags=flags)
        return self.child.pid

    def collector_lock_free(self):
        try:
            with FileLock(str(self.config.root / ".collector.lock"), timeout=0):
                return True
        except Timeout:
            return False

    def launch(self):
        if not self.collector_lock_free():
            self.save(status="watching", last_reason="another_collector_active")
            return False
        refreshing_policy = bool(self.state.get("policy_refresh_required"))
        if refreshing_policy:
            self.state.update(policy_refresh_required=False, price_basis_refresh_required=False, scope_retry_count=0,
                              qfq_policy_refresh_required=False,
                              scope_has_review=False, retry_symbols=None, last_retry_symbols=None,
                              scope_full_run_seen=False, next_restart_at=None, handled_job=None)
        is_retry = bool(self.state.get("next_restart_at")) and self.state.get("scope_retry_end") == str(self.end)
        # A new published date is a new full scope; never carry yesterday's
        # restricted retry list into the new day's market-wide increment.
        if self.state.get("scope_retry_end") != str(self.end):
            self.state.update(scope_retry_end=str(self.end), scope_retry_count=0,
                              scope_has_review=False, retry_symbols=None, last_retry_symbols=None,
                              scope_full_run_seen=False)
        if is_retry:
            selected = self.state.get("retry_symbols")
            if isinstance(selected, list):
                self.state["retry_symbols"] = [symbol for symbol in selected
                    if not _optional_symbol(symbol, getattr(self.config, "optional_markets", []))]
                if selected and not self.state["retry_symbols"]:
                    completed = self.state.get("scope_full_run_seen") and not self.state.get("scope_has_review")
                    self.finish_scope(Decision("completed" if completed else "needs_review",
                                               "optional_market_retry_deferred"),
                                      self.state.get("job_dir"), str(self.end))
                    return False
            if not self.policy.scope_retry_limit:
                self.finish_scope(Decision("needs_review", "scope_retry_limit_reached"),
                                  self.state.get("job_dir"), str(self.end))
                return False
            retry_count_before = self.state.get("scope_retry_count", 0)
            self.state["scope_retry_count"] = retry_count_before + 1
            self.state["last_retry_symbols"] = self.state.get("retry_symbols")
            if not self.writer.save(self.state):
                raise OSError("Cannot persist retry budget before launch")
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        job = self.data / "runs" / f"auto-{stamp}-{uuid.uuid4().hex[:8]}"
        pointer = {"job_dir": str(job), "status_file": str(job / "status.json"),
                   "started_at": now(), "end_date": str(self.end), "daemon_pid": os.getpid(),
                   "price_bases": self.state["price_bases"],
                   "qfq_policy": self.state["qfq_policy"],
                   "symbols": self.state.get("retry_symbols"),
                   "scope_retry_count": self.state.get("scope_retry_count", 0),
                   "scope_has_review": self.state.get("scope_has_review", False),
                   "scope_full_run_seen": self.state.get("scope_full_run_seen", False)}
        # Publish the intent before spawning, so a restarted daemon can adopt it.
        if not self.pointer_writer.save(pointer):
            raise OSError("Cannot persist collection launch intent")
        if refreshing_policy and not self.writer.save(self.state):
            raise OSError("Cannot persist tightened scope intent before launch")
        try:
            pid = self.launcher(job)
        except OSError as error:
            # Popen failure proves that this launch created no worker. Refund
            # only this attempt; keep the exact subset and previous history.
            if is_retry:
                self.state["scope_retry_count"] = retry_count_before
            pointer.update(launch_failed=True, launch_error=f"{type(error).__name__}: {error}",
                           scope_retry_count=self.state.get("scope_retry_count", 0))
            self.pointer_writer.save(pointer)
            self.save(status="blocked", job_dir=str(job), handled_job=str(job),
                      last_reason="collector_launch_failed", next_restart_at=None,
                      next_collection_at=None, finished_end_date=None)
            self.log("collector_launch_failed", job_dir=str(job), error=pointer["launch_error"],
                     retry_budget_refunded=is_retry, scope_retry_count=self.state.get("scope_retry_count", 0))
            return False
        pointer["launcher_pid"] = pid
        self.pointer_writer.save(pointer)
        self.save(status="watching", job_dir=str(job), last_reason="collector_started",
                  next_restart_at=None, next_collection_at=None, handled_job=None,
                  active_end_date=str(self.end), end_date=str(self.end),
                  last_retry_symbols=self.state.get("retry_symbols"))
        self.log("collector_started", job_dir=str(job), launcher_pid=pid,
                 retry_symbols=self.state.get("retry_symbols"),
                 scope_retry_count=self.state.get("scope_retry_count", 0))
        return True

    def handle_finished_job(self, job: Path, job_state: dict, requested_end: str | None,
                            pointer: dict | None = None) -> bool:
        events = job_events(job / "progress.jsonl")
        decision = decide_restart(job_state, events, job_state.get("exit_code"))
        result = next((e for e in reversed(events) if e.get("event") == "run_finished"), None)
        result = result or job_state.get("result", {})
        original_result = result
        started = next((e for e in events if e.get("event") == "run_started"), {})
        empty_scope = next((e for e in events if e.get("event") == "no_trading_sessions"), {})
        pointer = pointer or {}
        # A legacy raw-only run cannot certify a newly enabled price basis.
        # Use launch intent for crashes before run_started; live jobs have
        # already been adopted by tick() before reaching this decision.
        recorded_bases = (result.get("price_bases") or started.get("price_bases")
                          or empty_scope.get("price_bases") or job_state.get("price_bases")
                          or pointer.get("price_bases") or ["unadjusted"])
        if set(recorded_bases) != set(self.state["price_bases"]):
            self.state.update(policy_refresh_required=True, price_basis_refresh_required=True,
                              finished_end_date=None)
        recorded_qfq_policy = next((record["qfq_policy"]
                                    for record in (result, started, empty_scope, job_state, pointer)
                                    if "qfq_policy" in record), None)
        if recorded_qfq_policy != self.state["qfq_policy"]:
            self.state.update(policy_refresh_required=True, qfq_policy_refresh_required=True,
                              finished_end_date=None)
        markets = getattr(self.config, "optional_markets", [])
        result, required_events, errors_known = _required_report(result, events, markets)
        scope = requested_end or str(self.end)
        if (self.state.get("policy_refresh_required") and decision.action not in {"blocked", "stopped"}
                and not _global_source_stop(original_result, events)):
            self.save(status="watching", policy_refresh_required=True, handled_job=str(job),
                      finished_end_date=None, next_restart_at=None, next_collection_at=None,
                      scope_retry_end=scope, scope_retry_count=0, scope_has_review=False,
                      scope_full_run_seen=False, retry_symbols=None, last_retry_symbols=None,
                      last_reason=("price_basis_scope_changed" if self.state.get("price_basis_refresh_required")
                                   else "qfq_policy_changed" if self.state.get("qfq_policy_refresh_required")
                                   else "optional_market_policy_tightened"))
            return True
        saved_count = pointer.get("scope_retry_count", 0)
        if not isinstance(saved_count, int) or isinstance(saved_count, bool) or saved_count < 0:
            raise ValueError("Invalid persisted scope retry count")
        if self.state.get("scope_retry_end") != scope:
            self.state.update(scope_retry_end=scope, scope_retry_count=saved_count,
                              scope_has_review=bool(pointer.get("scope_has_review")),
                              scope_full_run_seen=bool(pointer.get("scope_full_run_seen")),
                              retry_symbols=pointer.get("symbols"), last_retry_symbols=pointer.get("symbols"))
        else:
            self.state["scope_retry_count"] = max(self.state.get("scope_retry_count", 0), saved_count)
        command_subset, command_symbols = command_selection(job_state.get("command", []))
        subset = (started.get("selection") == "subset" or command_subset
                  or isinstance(pointer.get("symbols"), list))
        if not subset and (started.get("selection") == "all" or job_state.get("command")):
            self.state["scope_full_run_seen"] = True
        targets = retry_selection(job_state, events)
        if targets is not None:
            targets = [symbol for symbol in targets if not _optional_symbol(symbol, markets)]
        # Preserve review items from the full run when a small retry later succeeds.
        failures = [e for e in required_events if e.get("event") == "security_checked"
                    and e.get("errors", 0) and e.get("symbol") not in (targets or [])]
        if isinstance(result.get("review_symbols"), list):
            # A failed redundant source may have been fully replaced by other
            # independent observations. Its diagnostic failure count is not an
            # unresolved data issue. Retry-only errors may still be repaired in
            # the next subset, without permanently flagging the whole scope.
            has_review = (bool(result["review_symbols"]) or bool(failures)
                          or bool(result.get("errors") and not targets))
        else:
            # Older reports did not distinguish repaired failures from review
            # work; retain their conservative aggregate interpretation.
            has_review = bool(result.get("permanent_source_failures") or failures)
        if has_review or result.get("industry_pending"):
            self.state["scope_has_review"] = True
        only_deferred = (bool(result.get("deferred_symbols")) and errors_known
                         and not result.get("errors") and not has_review and not result.get("industry_pending")
                         and not result.get("unprocessed") and targets == []
                         and not _global_source_stop(original_result, events))
        if only_deferred and decision.action in {"completed", "needs_review", "restart"}:
            decision = Decision("completed", "required_markets_completed")
            # A complete full-scope journal may prove that an old sticky flag
            # only described now-optional work. A successful subset cannot.
            selected = original_result.get("symbols_requested") or started.get("symbols_requested")
            visited = {event.get("symbol") for event in events
                       if event.get("event") in {"security_checked", "security_skipped"}}
            if (not subset and isinstance(selected, list) and selected and set(selected) == visited
                    and not original_result.get("unprocessed")):
                self.state["scope_has_review"] = False
        if markets:
            self.state["required_market_result"] = {
                "optional_markets": list(markets), "errors": result.get("errors"),
                "error_count_confirmed": errors_known, "deferred_symbols": result.get("deferred_symbols", []),
                "review_symbols": result.get("review_symbols"), "retry_symbols": targets,
                "industry_pending": result.get("industry_pending", {}),
            }
        if decision.action == "completed" and self.state.get("scope_has_review"):
            decision = Decision("needs_review", "pending_data_review")
        elif decision.action == "completed" and subset and not self.state.get("scope_full_run_seen"):
            decision = Decision("needs_review", "scope_verification_unconfirmed")
        if decision.action != "restart":
            return self.finish_scope(decision, str(job), requested_end)
        if result and targets is None:
            return self.finish_scope(Decision("needs_review", "retry_scope_unavailable"), str(job), requested_end)
        if targets == []:
            return self.finish_scope(Decision("needs_review", "pending_data_review"), str(job), requested_end)
        if not self.policy.scope_retry_limit:
            return self.finish_scope(Decision("needs_review", "scope_retry_limit_reached"), str(job), requested_end)
        previous = self.state.get("last_retry_symbols")
        if command_symbols is not None:
            previous = command_symbols
        elif pointer and isinstance(pointer.get("symbols"), list):
            previous = pointer["symbols"]
        elif previous is None:
            previous = self.state.get("retry_symbols")
        if subset and targets is None and previous is None:
            return self.finish_scope(Decision("needs_review", "retry_scope_unavailable"), str(job), requested_end)
        if isinstance(previous, list):
            original_previous = previous
            previous = [symbol for symbol in previous if not _optional_symbol(symbol, markets)]
            if targets is None and original_previous and not previous:
                return self.finish_scope(Decision("needs_review", "optional_retry_scope_unconfirmed"),
                                         str(job), requested_end)
        no_progress = targets is not None and previous is not None and set(targets) == set(previous)
        slow_retry = no_progress or self.state.get("scope_retry_count", 0) >= self.policy.scope_retry_limit
        self.reconcile_run(job_state)
        # A crash in a selected retry retains that selection; it must not expand
        # back to all securities. Exhausted quick retries continue at a low rate.
        self.state["retry_symbols"] = targets if targets is not None else previous
        self.schedule(decision, str(job), force_cooldown=slow_retry)
        return True

    def reconcile_run(self, job_state: dict):
        if not self.reconcile or not job_state.get("run_id"):
            return
        try:
            import psycopg
            from psycopg.types.json import Jsonb
            uuid.UUID(job_state["run_id"])
            with psycopg.connect(self.config.database_dsn, connect_timeout=5) as connection:
                connection.execute("""UPDATE ingestion_run SET status='failed', finished_at=now(),
                    summary=summary || %s WHERE id=%s AND status='running'""",
                    (Jsonb({"error": "Collector exited without a completed run report; watchdog retained checkpoints"}),
                     job_state["run_id"]))
        except Exception as error:
            self.log("run_reconciliation_failed", error=f"{type(error).__name__}: {error}")

    def schedule(self, decision: Decision, job: str | None, *, force_cooldown: bool = False):
        count = self.state["consecutive_restarts"] + 1
        delay, cooldown = backoff_delay(self.policy, count, decision.retry_after_seconds)
        if force_cooldown:
            delay, cooldown = max(delay, self.policy.cooldown_seconds), True
        deadline = datetime.fromtimestamp(self.clock() + delay, timezone.utc).isoformat()
        self.save(status="cooldown" if cooldown else "backoff", consecutive_restarts=count,
                  next_restart_at=deadline, cooldown_pending=cooldown,
                  next_collection_at=None, finished_end_date=None,
                  last_reason=decision.reason, handled_job=job)
        self.log("restart_scheduled", reason=decision.reason, delay_seconds=delay,
                 consecutive_restarts=count, job_dir=job)

    def tick(self) -> bool:
        """One bounded observation. False means supervision must stop."""
        if (self.data / "daemon.stop").exists():
            self.save(status="stopped", last_reason="watchdog_stop_requested",
                      next_restart_at=None, next_collection_at=None)
            return False
        if (self.data / "collector.stop").exists():
            self.save(status="stopped", last_reason="user_interrupted",
                      next_restart_at=None, next_collection_at=None)
            return False
        if self.state["status"] in {"completed", "needs_review", "blocked", "stopped"}:
            self.save()
            return False
        if self.follow_latest:
            self.end = self.config.publication_cutoff(self.instant())
            self.state["end_date"] = str(self.end)
        pointer = load_state(self.data / "current-collection.json")
        if not pointer and self.state.get("job_dir"):
            # Loss of the pointer must not discard a still-running known job.
            pointer = {"job_dir": self.state["job_dir"],
                       "end_date": self.state.get("active_end_date"),
                       "started_at": self.state["started_at"]}
        if pointer:
            job = Path(pointer["job_dir"]).resolve()
            if not job.is_relative_to(self.data.resolve()):
                raise ValueError("Collection job must be within configured data directory")
            job_state = load_state(job / "status.json")
            if job_state:
                self.state["job_dir"] = str(job)
                requested_end = self.requested_end(pointer, job_state)
                self.state["active_end_date"] = requested_end
                if self.state.get("scope_retry_end") == requested_end:
                    self.state["scope_retry_count"] = max(self.state.get("scope_retry_count", 0),
                                                         pointer.get("scope_retry_count", 0))
                alive = [self.probe(job_state.get(f"{role}_pid"), job_state.get("started_at"))
                         for role in ("collector", "supervisor")]
                if True in alive:
                    # Reap launched handles, but never terminate a live worker.
                    if self.child is not None:
                        self.child.poll()
                    age = self.clock() - datetime.fromisoformat(job_state["started_at"]).timestamp()
                    if age >= self.policy.stable_reset_seconds:
                        self.state["consecutive_restarts"] = 0
                    self.save(status="watching", last_reason="collector_alive", next_restart_at=None,
                              handled_job=None, next_collection_at=None)
                    return True
                if None in alive:
                    self.save(status="waiting_for_process_identity", last_reason="process_identity_unconfirmed")
                    return True
                if not self.collector_lock_free():
                    self.save(status="watching", last_reason="another_collector_active")
                    return True
                if not self.follow_latest and requested_end != str(self.end):
                    self.save(status="blocked", last_reason="different_collection_date_scope")
                    return False
                finished = self.state.get("finished_end_date")
                if self.follow_latest and finished and date.fromisoformat(finished) >= self.end:
                    # Completion is durable business state, independent of an
                    # intermittent PID/read failure changing the display status.
                    self.save(status="idle", handled_job=str(job), next_restart_at=None,
                              next_collection_at=self.next_collection_at(),
                              last_reason="scope_already_finished")
                    return True
                if self.state.get("handled_job") != str(job):
                    if not self.handle_finished_job(job, job_state, requested_end, pointer):
                        return False
                    if self.state["status"] == "idle":
                        return True
            else:
                elapsed = self.clock() - datetime.fromisoformat(pointer["started_at"]).timestamp()
                launcher_alive = self.probe(pointer.get("launcher_pid"), pointer.get("started_at"))
                if elapsed < 30 or launcher_alive is not False:
                    self.save(status="watching" if launcher_alive else "waiting_for_process_identity",
                              last_reason="waiting_for_runner_status")
                    return True
                if self.state.get("handled_job") != str(job):
                    # A damaged status may still have a durable final event.
                    if not self.handle_finished_job(job, {}, self.requested_end(pointer, {}), pointer):
                        return False
                    if self.state["status"] == "idle":
                        return True
        if self.follow_latest:
            finished_end = self.state.get("finished_end_date")
            if (self.end < self.config.start_date
                    or finished_end and date.fromisoformat(finished_end) >= self.end):
                self.save(status="idle", next_collection_at=self.next_collection_at())
                return True
            if self.state["status"] == "idle":
                self.state.update(status="watching", next_collection_at=None,
                                  consecutive_restarts=0, cooldown_pending=False)
        deadline = self.state.get("next_restart_at")
        if deadline:
            if self.clock() < datetime.fromisoformat(deadline).timestamp():
                self.save()
                return True
        if self.launch() and deadline:
            if self.state.get("cooldown_pending"):
                self.state["consecutive_restarts"] = 0
            self.save(restart_count=self.state["restart_count"] + 1, cooldown_pending=False)
        return True

    def run(self):
        while True:
            try:
                if not self.tick():
                    return 0
            except (OSError, ValueError, KeyError, TypeError) as error:
                # A transient status read must never cause a second collector.
                self.save(status="waiting_for_process_identity", last_reason=f"{type(error).__name__}: {error}")
                self.log("observation_failed", error=f"{type(error).__name__}: {error}")
            time.sleep(self.policy.poll_seconds)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Automatically resume failed collection processes")
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    scope = run.add_mutually_exclusive_group(required=True)
    scope.add_argument("--end", type=date.fromisoformat)
    scope.add_argument("--follow-latest", action="store_true",
                       help="Collect published daily increments and catch up after downtime")
    run.add_argument("--reset", action="store_true", help="Clear a previous stopped/terminal watchdog state")
    commands.add_parser("stop", help="Disable automatic restarts; current collection may finish")
    commands.add_parser("status")
    args = parser.parse_args(argv)
    config = Config.load(args.config)
    config.data_dir.mkdir(parents=True, exist_ok=True)
    if args.command == "stop":
        (config.data_dir / "daemon.stop").write_text(now(), encoding="utf-8")
        return 0
    if args.command == "status":
        state = load_state(config.data_dir / "daemon-state.json") or {"status": "unknown"}
        state["alive"] = tracked_process_alive(state.get("daemon_pid"), state.get("started_at"))
        if sys.stdout is not None:
            print(json.dumps(state, ensure_ascii=False, indent=2))
        return 0
    if args.end is not None and (args.end < config.start_date or args.end > config.publication_cutoff()):
        raise ValueError("Daemon end date outside configured collection scope")
    policy = Policy.from_dict(read_json(args.config).get("supervision", {}))
    try:
        with FileLock(str(config.root / ".daemon.lock"), timeout=0):
            daemon = Daemon(config, args.end, policy, config_path=args.config,
                            follow_latest=args.follow_latest)
            if args.reset:
                (config.data_dir / "daemon.stop").unlink(missing_ok=True)
                daemon.state.update(status="watching", next_restart_at=None, handled_job=None,
                                    consecutive_restarts=0, cooldown_pending=False,
                                    scope_retry_count=0, finished_end_date=None,
                                    scope_has_review=False, retry_symbols=None, last_retry_symbols=None,
                                    scope_full_run_seen=False)
            return daemon.run()
    except Timeout:
        return 0  # An existing watchdog already owns this workspace.


if __name__ == "__main__":
    raise SystemExit(main())
