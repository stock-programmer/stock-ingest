"""Persist provider-specific access pauses without blocking other providers."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from .runtime import StatusWriter, load_state
from .transport import SourceError


class SourceHealth:
    def __init__(self, data_dir: Path, scope: date, *, clock: Callable[[], datetime] | None = None):
        self.scope = str(scope)
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.path = Path(data_dir) / "source-health.json"
        self.writer = StatusWriter(self.path)
        self.state = load_state(self.path)
        if self.state is None:
            # Unknown cooldowns cannot authorize a fresh request. load_state
            # leaves corrupt generations intact for recovery or inspection.
            if any(self.path.parent.glob(self.path.name + "*.corrupt-*")):
                raise ValueError("Cannot recover source pause state")
            self.state = {"version": 1, "sources": {}}
        if self.state.get("version") != 1 or not isinstance(self.state.get("sources"), dict):
            raise ValueError("Invalid source health state")
        for source, entry in self.state["sources"].items():
            if not isinstance(source, str) or not isinstance(entry, dict):
                raise ValueError("Invalid source health entry")
            if (not isinstance(entry.get("raw_ids"), list) or not entry["raw_ids"]
                    or any(not isinstance(raw_id, str) for raw_id in entry["raw_ids"])):
                raise ValueError("Source pause is missing archived evidence")
            date.fromisoformat(entry["scope"])
            if entry.get("until") is not None:
                until = datetime.fromisoformat(entry["until"])
                if until.tzinfo is None:
                    raise ValueError("Source pause deadline must have a timezone")

    def paused(self, source: str) -> dict | None:
        entry = self.state["sources"].get(source)
        if entry is None:
            return None
        if entry.get("until") is not None:
            active = self.clock() < datetime.fromisoformat(entry["until"])
        else:
            active = entry["scope"] == self.scope
        return dict(entry) if active else None

    def pause(self, source: str, error: SourceError, raw_ids: list[str], *, delay_seconds: float | None) -> None:
        if not raw_ids:
            raise ValueError("Cannot suspend a source without archived evidence")
        instant = self.clock()
        entry = {"scope": self.scope, "observed_at": instant.isoformat(),
                 "until": (instant + timedelta(seconds=delay_seconds)).isoformat()
                          if delay_seconds is not None else None,
                 "http_status": error.http_status, "retry_after": error.retry_after,
                 "raw_ids": list(dict.fromkeys(raw_ids)), "message": str(error)}
        self.state["sources"][source] = entry
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.writer.save(self.state):
            raise OSError("Cannot persist source pause")

    def error(self, source: str, entry: dict) -> SourceError:
        delay = entry.get("retry_after")
        if entry.get("until") is not None:
            remaining = max(0.0, (datetime.fromisoformat(entry["until"]) - self.clock()).total_seconds())
            delay = str(remaining)
        error = SourceError(f"{source}: source paused after {entry.get('message', 'access failure')}",
                            entry["raw_ids"][-1], entry.get("http_status"), delay)
        error.source_paused = True
        error.raw_ids = list(entry["raw_ids"])
        return error
