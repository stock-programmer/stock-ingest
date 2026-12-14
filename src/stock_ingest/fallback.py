"""Request extra sources only for dates whose validation is still unresolved."""
from __future__ import annotations

from copy import deepcopy
from datetime import date

from .models import Batch, CheckResult
from .providers import ProviderError


def pending_windows(result: CheckResult, start: date, end: date) -> list[tuple[date, date]]:
    if start > end:
        raise ValueError("Fallback start must not follow end")
    if any(issue.severity == "error" and issue.date is None for issue in result.issues):
        return [(start, end)]
    expected = sorted({day for day in result.expected_dates if start <= day <= end})
    checked = set(result.checked_dates)
    if not expected:
        return []
    if not any(day in checked for day in expected):
        return [(start, end)]
    windows = []
    first = last = None
    for day in expected:
        if day in checked:
            if first is not None:
                windows.append((first, last))
                first = last = None
        else:
            first = first or day
            last = day
    if first is not None:
        windows.append((first, last))
    return windows


_WINDOW_FIELDS = {
    "requested_start", "requested_end", "returned_start", "returned_end",
    "returned_rows", "out_of_range_rows", "requested_count", "possible_window_truncation",
    "request_windows",  # Provider-internal chunks vary with each requested date range.
}


def _stable_metadata(batch: Batch) -> dict:
    metadata = {key: value for key, value in batch.metadata.items() if key not in _WINDOW_FIELDS}
    # An omitted family means the source itself, as in the validator.
    metadata.setdefault("source_family", batch.source)
    return metadata


def fetch_windows(fetch_one, transport, provider, symbol: str,
                  windows: list[tuple[date, date]], attempts: int):
    """Use the normal fetch path for every window, retaining successful prefixes.

    ``fetch_one`` is cli.fetch_source: it owns retries, raw hash checks and the
    shared transport's post-request gate. This module adds no competing retry
    loop or delay. An error stops this source, but does not discard earlier
    successful windows or the failed request's raw archive references.
    """
    windows = list(windows)
    if attempts < 1:
        raise ValueError("source_attempts must be positive")
    for index, (start, end) in enumerate(windows):
        if start > end or (index and start <= windows[index - 1][1]):
            raise ValueError("Fallback windows must be ascending and non-overlapping")
    plan = [{"start": str(start), "end": str(end)} for start, end in windows]
    batches, failures, completed = [], [], []

    def merged(error_window=None):
        if not batches:
            return None
        bars = sorted((bar for batch in batches for bar in batch.bars), key=lambda bar: bar.date)
        metadata = deepcopy(batches[0].metadata)
        metadata.update({
            "requested_start": plan[0]["start"], "requested_end": plan[-1]["end"],
            "requested_windows": deepcopy(plan), "completed_windows": deepcopy(completed),
            "returned_start": str(bars[0].date) if bars else None,
            "returned_end": str(bars[-1].date) if bars else None,
            "returned_rows": sum(batch.metadata.get("returned_rows", len(batch.bars)) for batch in batches),
            "out_of_range_rows": sum(batch.metadata.get("out_of_range_rows", 0) for batch in batches),
            "possible_window_truncation": any(batch.metadata.get("possible_window_truncation", False)
                                               for batch in batches),
            "requested_count": None,
            "window_metadata": [deepcopy(batch.metadata) for batch in batches],
            "window_incomplete": error_window is not None,
        })
        if error_window is not None:
            metadata["failed_window"] = deepcopy(error_window)
        if any("request_windows" in batch.metadata for batch in batches):
            metadata["request_windows"] = [deepcopy(window) for batch in batches
                                           for window in batch.metadata.get("request_windows", [])]
        return Batch(batches[0].source, symbol, bars,
                     list(dict.fromkeys(raw_id for batch in batches for raw_id in batch.raw_ids)), metadata)

    for index, (start, end) in enumerate(windows):
        batch, attempts_failed, error = fetch_one(transport, provider, symbol, start, end, attempts)
        marker = {"window": plan[index].copy(), "window_index": index + 1}
        failures.extend({**failure, **marker} for failure in attempts_failed)
        if error is None:
            if not isinstance(batch, Batch):
                error = ProviderError("Fallback window returned no Batch")
            elif batch.symbol != symbol:
                error = ProviderError("Fallback window security does not match the request")
            elif batches and batch.source != batches[0].source:
                error = ProviderError("Fallback source changed between windows")
            elif batches and _stable_metadata(batch) != _stable_metadata(batches[0]):
                error = ProviderError("Fallback source metadata changed between windows")
            if error is not None:
                failures.append({"attempt": 1, "provider": type(provider).__name__,
                                 "error": f"{type(error).__name__}: {error}",
                                 "raw_ids": list(batch.raw_ids) if isinstance(batch, Batch) else [],
                                 "retryable": False, "stop_reason": "configuration_or_data_error",
                                 **marker})
        if error is not None:
            if not attempts_failed and not (failures and failures[-1].get("window_index") == index + 1):
                failures.append({"provider": type(provider).__name__,
                                 "error": f"{type(error).__name__}: {error}",
                                 "raw_ids": list(batch.raw_ids) if isinstance(batch, Batch) else [],
                                 **marker})
            return merged(plan[index]), failures, error
        batches.append(batch)
        completed.append(plan[index].copy())
    return merged(), failures, None
