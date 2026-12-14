from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar
from urllib.parse import urlparse, urljoin

import requests

T = TypeVar("T")


class SourceError(RuntimeError):
    def __init__(self, message: str, raw_id: str | None = None, http_status: int | None = None,
                 retry_after: str | None = None):
        super().__init__(message)
        self.raw_id = raw_id
        self.http_status = http_status
        self.retry_after = retry_after


class RequestGate:
    """A single logical wire request, followed by a delay even on failure."""

    def __init__(self, delay: float = 1, *, sleep: Callable = time.sleep):
        self.delay = delay
        self.sleep = sleep
        self._lock = threading.Lock()

    def run(self, fn: Callable[[], T]) -> T:
        with self._lock:
            try:
                return fn()
            finally:
                self.sleep(self.delay)


class Transport:
    def __init__(self, data_dir: Path, delay: float = 1, timeout: float = 20,
                 proxy_mode: str = "direct"):
        self.raw_dir = Path(data_dir) / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.gate = RequestGate(delay)
        self.timeout_seconds = timeout
        self.session = requests.Session()
        self.session.trust_env = proxy_mode == "system"
        self.session.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "*/*"})
        self.raw_ids: list[str] = []

    def archive(self, source: str, operation: str, params: Any, body: bytes,
                **extra: Any) -> str:
        raw_id = uuid.uuid4().hex
        metadata = {"raw_id": raw_id, "source": source, "operation": operation,
                    "params": params, "retrieved_at": datetime.now(timezone.utc).isoformat(),
                    "sha256": hashlib.sha256(body).hexdigest(), "byte_length": len(body),
                    **extra}
        # Source evidence must reach disk before a database transaction can cite it.
        body_path = self.raw_dir / f"{raw_id}.bin"
        metadata_path = self.raw_dir / f"{raw_id}.json"
        body_path.write_bytes(body)
        metadata_path.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        for path in (body_path, metadata_path):
            with path.open("rb+") as stream:
                stream.flush()
                os.fsync(stream.fileno())
        self.raw_ids.append(raw_id)
        return raw_id

    def call(self, source: str, operation: str, params: Any,
             fn: Callable[[], T]) -> tuple[T, str]:
        try:
            result = self.gate.run(fn)
        except Exception as exc:
            raw_id = self.archive(source, operation, params, getattr(exc, "raw_body", b""),
                                  error=f"{type(exc).__name__}: {exc}")
            raise SourceError(f"{source}/{operation}: {exc}", raw_id) from exc
        body = result if isinstance(result, bytes) else json.dumps(result, ensure_ascii=False, default=str).encode("utf-8")
        return result, self.archive(source, operation, params, body)

    def _request(self, method: str, url: str, *, params=None, data=None,
                 headers=None) -> tuple[bytes, str]:
        # Follow redirects ourselves: each wire request is paced and archived.
        for _ in range(6):
            source = urlparse(url).hostname or url
            request_params = {"query": params, "form": data}
            try:
                response = self.gate.run(lambda: self.session.request(
                    method, url, params=params, data=data, headers=headers,
                    allow_redirects=False,
                    timeout=(min(10, self.timeout_seconds), self.timeout_seconds)))
            except requests.RequestException as exc:
                raw_id = self.archive(source, method, request_params, b"", url=url,
                                      error=f"{type(exc).__name__}: {exc}")
                raise SourceError(f"{source}: {exc}", raw_id) from exc
            raw_id = self.archive(source, method, request_params, response.content,
                                  url=response.url, http_status=response.status_code,
                                  content_type=response.headers.get("Content-Type"),
                                  last_modified=response.headers.get("Last-Modified"),
                                  retry_after=response.headers.get("Retry-After"))
            if response.status_code in {301, 302, 303, 307, 308} and response.headers.get("Location"):
                url = urljoin(response.url, response.headers["Location"])
                if urlparse(url).scheme not in {"http", "https"}:
                    raise SourceError("Unsupported redirect scheme", raw_id)
                params = None
                if response.status_code == 303 or (response.status_code in {301, 302} and method == "POST"):
                    method, data = "GET", None
                continue
            if response.status_code != 200:
                raise SourceError(f"{source}: HTTP {response.status_code}", raw_id, response.status_code,
                                  response.headers.get("Retry-After"))
            return response.content, raw_id
        raise SourceError("Too many redirects", raw_id)

    def get(self, url: str, params=None, headers=None) -> tuple[bytes, str]:
        return self._request("GET", url, params=params, headers=headers)

    def post(self, url: str, data=None, headers=None) -> tuple[bytes, str]:
        return self._request("POST", url, data=data, headers=headers)

    def close(self):
        self.session.close()
