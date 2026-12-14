"""Run one collection with independent on-disk logs and status reporting."""
from __future__ import annotations

import argparse
from pathlib import Path
import subprocess  # Re-exported for existing fault-injection tests.
import sys

from stock_ingest.runtime import StatusWriter, read_events, run_job


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job-dir", type=Path, required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--sync-metadata", action="store_true")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--symbols", help="Restrict a retry to the selected securities")
    selection.add_argument("--symbols-file", type=Path, help="JSON file containing the exact retry securities")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    command = [sys.executable, "-u", "-m", "stock_ingest", "--config", str(args.config.resolve()),
               "collect", "--end", args.end]
    if args.sync_metadata:
        command.append("--sync-metadata")
    if args.symbols:
        command.extend(["--symbols", args.symbols])
    if args.symbols_file is not None:
        command.extend(["--symbols-file", str(args.symbols_file.resolve())])
        return run_job(root, args.job_dir, command, symbols_file=args.symbols_file)
    return run_job(root, args.job_dir, command)


if __name__ == "__main__":
    raise SystemExit(main())
