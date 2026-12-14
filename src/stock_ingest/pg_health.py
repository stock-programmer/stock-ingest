"""Read-only SQL health probe; the launcher also bounds the whole process.

Only SELECT 1 is executed. Never serialize driver/configuration exceptions: they
can contain connection strings or passwords. The Windows launcher supplies a
separate hard deadline in case an unresponsive server cannot enforce its SQL
timeout or the client cannot complete a cancellation.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import time
import uuid

import psycopg

from .config import Config


def check_health(config_path: Path, *, connect_timeout: int = 8,
                 query_timeout: int = 8, check_id: str | None = None) -> dict:
    started = time.monotonic()
    record = {
        "check_id": check_id or str(uuid.uuid4()),
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "status": "unhealthy", "stage": "configuration", "failure_kind": None,
        "error_type": None, "sqlstate": None,
        "connect_ms": None, "query_ms": None, "total_ms": None,
    }
    connection = None
    stage_started = started
    try:
        config = Config.load(config_path)
        record["stage"] = "connect"
        stage_started = time.monotonic()
        connection = psycopg.connect(
            config.database_dsn, connect_timeout=connect_timeout, autocommit=True,
            application_name="stock_ingest_pg_health",
            options=("-c default_transaction_read_only=on "
                     f"-c statement_timeout={query_timeout * 1000} "
                     f"-c lock_timeout={query_timeout * 1000}"),
        )
        record["connect_ms"] = round((time.monotonic() - stage_started) * 1000, 1)
        record["stage"] = "query"
        stage_started = time.monotonic()
        row = connection.execute("SELECT 1").fetchone()
        record["query_ms"] = round((time.monotonic() - stage_started) * 1000, 1)
        if row != (1,):
            record["failure_kind"] = "unexpected_result"
        else:
            record.update(status="healthy", stage="complete")
    except Exception as error:
        stage = record["stage"]
        elapsed_ms = round((time.monotonic() - stage_started) * 1000, 1)
        if stage in {"connect", "query"}:
            record[f"{stage}_ms"] = elapsed_ms
        code = getattr(error, "sqlstate", None)
        record["sqlstate"] = code if isinstance(code, str) and re.fullmatch(r"[A-Z0-9]{5}", code) else None
        record["error_type"] = type(error).__name__
        if isinstance(error, psycopg.errors.ConnectionTimeout):
            record["failure_kind"] = "connect_timeout"
        elif stage == "query" and code == "57014":
            record["failure_kind"] = "query_timeout"
        else:
            record["failure_kind"] = f"{stage}_error"
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception as error:
                record.update(status="unhealthy", failure_kind="close_error",
                              error_type=type(error).__name__)
        record["total_ms"] = round((time.monotonic() - started) * 1000, 1)
    return record


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--check-id")
    parser.add_argument("--connect-timeout", type=int, choices=range(1, 31), default=8)
    parser.add_argument("--query-timeout", type=int, choices=range(1, 31), default=8)
    args = parser.parse_args(argv)
    result = check_health(args.config, connect_timeout=args.connect_timeout,
                          query_timeout=args.query_timeout, check_id=args.check_id)
    output_failed = False
    if args.output:
        temporary = args.output.with_name(args.output.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            temporary.write_text(json.dumps(result, ensure_ascii=True) + "\n", encoding="utf-8")
            temporary.replace(args.output)
        except OSError as error:
            # A stale file must not masquerade as the current check. The caller
            # verifies check_id as well as the process exit code.
            result["diagnostic_error_type"] = type(error).__name__
            output_failed = True
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
    print(json.dumps(result, ensure_ascii=True), flush=True)
    return 2 if output_failed else (0 if result["status"] == "healthy" else 1)


if __name__ == "__main__":
    raise SystemExit(main())
