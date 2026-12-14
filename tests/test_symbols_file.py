"""Large, validated retry selections travel through a file rather than argv."""
import argparse
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli


def test_symbols_file_keeps_all_5224_codes_in_order(tmp_path):
    symbols = [f"sh.{600000 + index}" for index in range(5224)]
    path = tmp_path / "symbols.json"
    path.write_text(json.dumps(symbols), encoding="utf-8")
    assert cli.symbols_file_arg(str(path)) == symbols


def test_symbols_file_normalizes_and_deduplicates_without_reordering(tmp_path):
    path = tmp_path / "symbols.json"
    path.write_text(json.dumps([" SZ.000001 ", "sh.600001", "sz.000001"]), encoding="utf-8-sig")
    assert cli.symbols_file_arg(str(path)) == ["sz.000001", "sh.600001"]
    assert cli.symbols_arg(" SZ.000001 ,sh.600001,sz.000001") == ["sh.600001", "sz.000001"]


@pytest.mark.parametrize("value", [None, {}, "sh.600001", [], [1], [None], [True],
                                    ["sh600001"], ["sh.600001,sz.000001"], [""], ["sh.600001", "bad"]])
def test_invalid_selection_file_never_means_all_symbols(tmp_path, value):
    path = tmp_path / "symbols.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(argparse.ArgumentTypeError):
        cli.symbols_file_arg(str(path))


@pytest.mark.parametrize("content", [b"[", b"", b"\xff\xfe"])
def test_unreadable_or_partial_json_is_rejected(tmp_path, content):
    path = tmp_path / "symbols.json"
    path.write_bytes(content)
    with pytest.raises(argparse.ArgumentTypeError):
        cli.symbols_file_arg(str(path))
    with pytest.raises(argparse.ArgumentTypeError):
        cli.symbols_file_arg(str(tmp_path / "missing.json"))


def test_cli_passes_large_file_selection_to_existing_collect_scope(monkeypatch, tmp_path):
    symbols = [f"sh.{600000 + index}" for index in range(5224)]
    path = tmp_path / "symbols.json"
    path.write_text(json.dumps(symbols), encoding="utf-8")
    config = SimpleNamespace(root=tmp_path, database_dsn="unused", data_dir=tmp_path,
        amount_tolerance_cny=Decimal(0), post_request_delay_seconds=1,
        request_timeout_seconds=20, http_proxy_mode="direct", qfq_enabled=False)
    received = []
    monkeypatch.setattr(cli.Config, "load", lambda _: config)
    monkeypatch.setattr(cli, "Database", lambda *_a, **_k: object())
    monkeypatch.setattr(cli, "Transport", lambda *_: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(cli, "collect", lambda _c, _d, _t, args: received.append(args.symbols) or 0)
    assert cli.main(["collect", "--symbols-file", str(path)]) == 0
    assert received == [symbols]


def test_cli_rejects_conflicting_selection_before_configuration_or_collection(monkeypatch, tmp_path):
    path = tmp_path / "symbols.json"
    path.write_text('["sh.600001"]', encoding="utf-8")
    monkeypatch.setattr(cli.Config, "load", lambda _: pytest.fail("Selection was not rejected during parsing"))
    assert cli.main(["collect", "--symbols", "sh.600001", "--symbols-file", str(path)]) == 2


def test_cli_rejects_empty_file_selection_before_configuration_or_collection(monkeypatch, tmp_path):
    path = tmp_path / "symbols.json"
    path.write_text("[]", encoding="utf-8")
    monkeypatch.setattr(cli.Config, "load", lambda _: pytest.fail("Empty selection expanded into collection"))
    assert cli.main(["collect", "--symbols-file", str(path)]) == 2
