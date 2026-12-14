"""Process log and status handling shared by the runner and its watchdog."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc).isoformat()


def configured_price_bases(config) -> list[str]:
    return ["unadjusted", "qfq"] if getattr(config, "qfq_enabled", False) else ["unadjusted"]


def configured_qfq_policy(config) -> dict | None:
    """Persist ordered routing and validation version independently of dates."""
    if not getattr(config, "qfq_enabled", False):
        return None
    return {"rule_version": "qfq_arbitration_v4_tencent_unresolved",
            "sources": {market: list(sources) for market, sources in config.qfq_sources.items()},
            "fallback_sources": {market: list(getattr(config, "qfq_fallback_sources", {}).get(market, []))
                                 for market in config.qfq_sources}}


def _read_state(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(value, dict):
        raise ValueError("State must be a JSON object")
    return value


def _durable_write(path: Path, value: dict | list):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    # write_text closes its handle, but does not force pending file data to disk.
    with path.open("rb+") as stream:
        stream.flush()
        os.fsync(stream.fileno())


def read_symbols_file(path: Path) -> list[str]:
    symbols = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    if (not isinstance(symbols, list) or not symbols
            or any(not isinstance(symbol, str) or re.fullmatch(r"(?:sh|sz|bj)\.\d{6}", symbol) is None
                   for symbol in symbols) or len(symbols) != len(set(symbols))):
        raise ValueError("Retry symbols file must contain unique canonical security symbols")
    return symbols


def write_symbols_file(path: Path, symbols: list[str]):
    temporary = path.with_suffix(".tmp")
    _durable_write(temporary, symbols)
    if read_symbols_file(temporary) != symbols:
        raise ValueError("Retry symbols changed during serialization")
    temporary.replace(path)


def command_selection(command: list[str]) -> tuple[bool, list[str] | None]:
    """Recover exact persisted subset intent, including pre-run_started crashes."""
    for index, argument in enumerate(command):
        option, _, inline = argument.partition("=")
        if option not in {"--symbols", "--symbols-file"}:
            continue
        value = inline if "=" in argument else command[index + 1] if index + 1 < len(command) else None
        if not value:
            return True, None
        try:
            return True, read_symbols_file(Path(value)) if option == "--symbols-file" else value.split(",")
        except (OSError, ValueError, UnicodeError):
            return True, None
    return False, None


def _quarantine_state(path: Path):
    suffix = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    target = path.with_name(f"{path.name}.corrupt-{suffix}-{uuid.uuid4().hex[:8]}")
    path.replace(target)


def load_state(path: Path) -> dict | None:
    """Recover durable status; never mistake a corrupt file for a live process.

    Invalid bytes are preserved for diagnosis. Filesystem errors still propagate
    so an inaccessible status cannot be mistaken for permission to launch.
    """
    path = Path(path)
    try:
        return _read_state(path)
    except FileNotFoundError:
        pass
    except (UnicodeError, ValueError):
        _quarantine_state(path)
    backup = path.with_suffix(path.suffix + ".bak")
    try:
        value = _read_state(backup)
    except FileNotFoundError:
        return None
    except (UnicodeError, ValueError):
        _quarantine_state(backup)
        return None
    temporary = path.with_suffix(".restore.tmp")
    _durable_write(temporary, value)
    temporary.replace(path)
    return value


class StatusWriter:
    """A status-file reader must never be able to stop the actual collection."""

    def __init__(self, path: Path):
        self.path = path
        self._saved_payload = None
        self._saved_stat = None
        self._saved_at = 0.0
        self._updated_at = None

    @staticmethod
    def _payload(state):
        return json.dumps({key: value for key, value in state.items() if key != "updated_at"},
                          ensure_ascii=False, sort_keys=True)

    def _stat(self):
        try:
            stat = self.path.stat()
            return stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size
        except OSError:
            return None

    def save(self, state: dict) -> bool:
        # Repeated watchdog observations need a heartbeat, not two fsyncs on
        # every poll. Changed state and externally replaced files still write
        # immediately; retain a bounded 30-second heartbeat when unchanged.
        if (self._saved_payload is not None and self._payload(state) == self._saved_payload
                and time.monotonic() - self._saved_at < 30
                and self._saved_stat is not None and self._stat() == self._saved_stat):
            state["updated_at"] = self._updated_at
            return True
        state["updated_at"] = now()
        temporary = self.path.with_suffix(".tmp")
        for attempt in range(4):
            try:
                # Retain the previous valid generation before publishing a new one.
                # Corrupt status is diagnostic evidence, never a valid backup.
                try:
                    previous = _read_state(self.path)
                except FileNotFoundError:
                    previous = None
                except (UnicodeError, ValueError):
                    _quarantine_state(self.path)
                    previous = None
                if previous is not None:
                    backup = self.path.with_suffix(self.path.suffix + ".bak")
                    # Distinct from status.tmp used for the primary replacement.
                    backup_temp = backup.with_name(backup.name + ".tmp")
                    _durable_write(backup_temp, previous)
                    backup_temp.replace(backup)
                _durable_write(temporary, state)
                temporary.replace(self.path)
                self._saved_payload = self._payload(state)
                self._saved_stat = self._stat()
                self._saved_at = time.monotonic()
                self._updated_at = state["updated_at"]
                return True
            except OSError as error:
                state["status_write_failures"] = state.get("status_write_failures", 0) + 1
                state["last_status_write_error"] = f"{type(error).__name__}: {error}"
                if attempt < 3:
                    time.sleep(0.1 * (attempt + 1))
        # Even permanent permission problems should only degrade monitoring.
        try:
            with (self.path.parent / "supervisor.log").open("a", encoding="utf-8") as stream:
                stream.write(f"{now()} status_write_failed: {state['last_status_write_error']}\n")
        except OSError:
            pass
        return False


def qfq_report_summary(report: dict) -> dict:
    """Keep progress compact; the database and report archive retain evidence."""
    fields = ("symbol", "status", "window", "rule_version", "sources", "attempted_sources",
              "matching_rows", "verified_rows", "arbitration_counts", "confirmed_suspensions",
              "issue_counts", "cleanup_failures", "report_ref", "collection_mode", "collection_reason",
              "new_verified_rows", "reused_verified_rows")
    summary = {key: report[key] for key in fields if key in report}
    if isinstance(report.get("history_check"), dict):
        summary["history_check"] = {key: report["history_check"][key]
                                    for key in ("method", "source", "checked_rows", "previous_window",
                                                "prior_validation_reused")
                                    if key in report["history_check"]}
    if "issues" in report:
        counts = {}
        for issue in report["issues"]:
            kind = issue.get("kind", "unknown")
            severity = issue.get("severity", "error")
            bucket = counts.setdefault(kind, {})
            bucket[severity] = bucket.get(severity, 0) + 1
        summary["issue_counts"] = counts
    summary["summary_only"] = True
    return summary


def compact_qfq_result(result):
    if not isinstance(result, dict):
        return result
    compact = dict(result)
    if isinstance(result.get("report"), dict):
        compact["report"] = qfq_report_summary(result["report"])
    return compact


def compact_event(event: dict, *, for_state=False) -> dict:
    compact = dict(event)
    if isinstance(event.get("qfq"), dict):
        compact["qfq"] = compact_qfq_result(event["qfq"])
    if for_state:
        # The full run result remains in state['result'] and the journal. Avoid
        # serializing the same market-wide selections again in last_event.
        for key in ("symbols_requested", "retry_symbols", "review_symbols", "deferred_symbols"):
            if isinstance(compact.get(key), list):
                compact[key + "_count"] = len(compact.pop(key))
    return compact


def read_events(stream, state: dict) -> bool:
    changed = False
    while True:
        offset = stream.tell()
        line = stream.readline()
        if not line:
            break
        if not line.endswith(b"\n"):
            # The child may still be writing this event. Retry the full line.
            stream.seek(offset)
            break
        try:
            event = json.loads(line)
        except (ValueError, UnicodeDecodeError):
            continue
        if not isinstance(event, dict):
            continue
        changed = True
        state["last_event"] = compact_event(event, for_state=True)
        if event.get("event") == "run_started":
            state["run_id"] = event["run_id"]
            state["total_symbols"] = event["symbols"]
            state["price_bases"] = event.get("price_bases", ["unadjusted"])
            state["qfq_policy"] = event.get("qfq_policy")
        elif event.get("event") in {"security_checked", "security_skipped"}:
            state["last_progress"] = state["last_event"]
        elif event.get("event") == "run_finished":
            state["result"] = event
            state["price_bases"] = event.get("price_bases", state.get("price_bases", ["unadjusted"]))
            state["qfq_policy"] = event.get("qfq_policy", state.get("qfq_policy"))
        elif event.get("event") == "no_trading_sessions":
            state["price_bases"] = event.get("price_bases", ["unadjusted"])
            state["qfq_policy"] = event.get("qfq_policy")
    return changed


def run_job(root: Path, job_dir: Path, command: list[str], poll_seconds: float = 0.5,
            *, symbols_file: Path | None = None) -> int:
    job_dir = job_dir.resolve()
    if job_dir.exists():
        # The daemon prepares only its atomic subset input. Never reuse logs
        # from an existing run or silently overwrite an unrelated directory.
        supplied = symbols_file.resolve() if symbols_file is not None else None
        if supplied != job_dir / "symbols.json" or set(job_dir.iterdir()) != {supplied} or not supplied.is_file():
            raise FileExistsError(f"Collection job directory already exists: {job_dir}")
        # Preserve mkdir(exist_ok=False)'s single-owner guarantee when the
        # directory was prepared by the daemon before this runner existed.
        with (job_dir / ".runner-started").open("x", encoding="utf-8") as claim:
            claim.write(str(os.getpid()))
    else:
        job_dir.mkdir(parents=True, exist_ok=False)
    writer = StatusWriter(job_dir / "status.json")
    state = {"status": "starting", "started_at": now(), "supervisor_pid": os.getpid(),
             "command": command, "stdout": str(job_dir / "progress.jsonl"),
             "stderr": str(job_dir / "stderr.log")}
    dirty = not writer.save(state)
    try:
        # Inherited disk handles remain valid even if this supervisor exits.
        # A stdout PIPE ties collection survival to the status reader's life.
        with (job_dir / "progress.jsonl").open("wb", buffering=0) as log, \
                (job_dir / "stderr.log").open("wb", buffering=0) as errors:
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            process = subprocess.Popen(command, cwd=root, stdout=log, stderr=errors,
                                       creationflags=flags)
            state.update(status="running", collector_pid=process.pid)
            dirty = not writer.save(state)
            with (job_dir / "progress.jsonl").open("rb") as reader:
                while True:
                    return_code = process.poll()
                    changed = read_events(reader, state)
                    if changed or dirty:
                        dirty = not writer.save(state)
                    if return_code is not None:
                        break
                    time.sleep(poll_seconds)
            state["exit_code"] = return_code
            result = state.get("result", {})
            # An exit alone is not proof that all requested data was verified.
            if result.get("status") == "completed" and return_code == 0:
                state["status"] = "completed"
            elif result.get("status") == "incomplete" and return_code == 2:
                state["status"] = "incomplete"
            elif return_code == 130:
                state["status"] = "interrupted"
            else:
                state["status"] = "failed"
            return return_code
    except BaseException as error:
        state.update(status="supervisor_failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        state["finished_at"] = now()
        writer.save(state)

