from datetime import date
from unittest.mock import Mock
from contextlib import nullcontext
from types import SimpleNamespace
from decimal import Decimal
import json

import pytest

from stock_ingest.board_cli import Collector, StopRequested, missing_windows, terminal_state, CheckedTransport, write_status
from stock_ingest.transport import Transport
from filelock import FileLock, Timeout
from stock_ingest.board_provider import BoardProviderError
from stock_ingest.transport import SourceError


DAY = date(2026, 9, 30)
BOARD = {"source": "eastmoney", "board_type": "industry", "code": "BK0475", "name": "银行"}


def bar(close="100"):
    from decimal import Decimal
    return {"trade_date": DAY, "open": Decimal("100"), "high": Decimal("120"),
            "low": Decimal("90"), "close": Decimal(close), "volume": None, "amount": None, "raw_ids": ["raw"]}


def test_checkpoint_keeps_hole_before_later_success():
    windows = missing_windows(date(2024, 1, 1), date(2026, 9, 30), [
        {"requested_start": date(2024, 1, 1), "requested_end": date(2024, 12, 31)},
        {"requested_start": date(2026, 1, 1), "requested_end": date(2026, 9, 30)}], DAY)
    assert windows == [(date(2025, 1, 1), date(2025, 12, 31)), (date(2026, 9, 24), DAY)]


def test_old_floor_extension_and_overlap():
    windows = missing_windows(date(2025, 6, 1), DAY, [
        {"requested_start": date(2026, 6, 1), "requested_end": DAY}], DAY)
    assert windows == [(date(2025, 6, 1), date(2025, 12, 31)),
                       (date(2026, 1, 1), date(2026, 5, 31)), (date(2026, 9, 24), DAY)]


def setup(tmp_path):
    db = Mock()
    db.list_boards.return_value = [BOARD]
    db.bar_windows.return_value = []
    db.latest_bar_date.return_value = None
    provider = Mock(source="eastmoney", channel="eastmoney_official", close_observations=None,
                    verification_channels=[])
    provider.catalog.return_value = [BOARD]
    provider.members.return_value = ([{"symbol": "sz.000001", "name": "平安银行"}], ["r1"])
    provider.bars.return_value = [bar()]
    return db, provider, Collector(db, tmp_path, attempts=1, sleep=lambda _: None)


def test_member_update_survives_daily_failure_without_empty_checkpoint(tmp_path):
    db, provider, collector = setup(tmp_path)
    provider.bars.return_value = []
    collector.collect_source(provider, ["industry"], DAY, DAY)
    db.save_bars.assert_not_called()
    db.save_members.assert_called_once()
    assert collector.state["errors"][0]["dataset"] == "daily"


def test_bad_members_preserve_database_snapshot(tmp_path):
    db, provider, collector = setup(tmp_path)
    provider.members.side_effect = BoardProviderError("Truncated list")
    collector.collect_source(provider, ["industry"], DAY, DAY)
    db.save_members.assert_not_called()
    db.save_bars.assert_called_once()


def test_stop_during_network_response_prevents_publish(tmp_path):
    db, provider, collector = setup(tmp_path)
    def members(board):
        collector.stop_path.touch()
        return [{"symbol": "sz.000001", "name": "平安银行"}], ["r1"]
    provider.members.side_effect = members
    with pytest.raises(StopRequested):
        collector.collect_source(provider, ["industry"], DAY, DAY, datasets=("members",))
    db.save_members.assert_not_called()


def test_source_circuit_stops_repeated_outage(tmp_path):
    db, provider, collector = setup(tmp_path)
    collector.failure_limit = 2
    db.list_boards.return_value = [{**BOARD, "code": f"BK000{i}"} for i in range(5)]
    provider.members.side_effect = BoardProviderError("source unavailable")
    collector.collect_source(provider, ["industry"], DAY, DAY, datasets=("members",))
    assert provider.members.call_count == 2
    assert sum(call.args[2] == "PARTIAL" for call in db.record_status.call_args_list) == 3


def test_catalog_failure_does_not_delete_cached_boards(tmp_path):
    db, provider, collector = setup(tmp_path)
    provider.catalog.side_effect = BoardProviderError("missing page")
    collector.collect_source(provider, ["industry"], DAY, DAY)
    db.upsert_catalog.assert_not_called()
    db.save_bars.assert_called_once()
    assert collector.state["errors"][0]["dataset"] == "catalog"


def test_source_lag_is_rechecked_from_actual_bar_even_if_request_completed(tmp_path):
    db, provider, collector = setup(tmp_path)
    collector.collect_source(provider, ["industry"], date(2026, 9, 1), date(2026, 10, 2), datasets=("daily",))
    assert db.save_bars.call_args.args[-1] == date(2026, 10, 2)
    assert missing_windows(date(2026, 9, 1), date(2026, 10, 2), [
        {"requested_start": date(2026, 9, 1), "requested_end": date(2026, 10, 2)}], DAY) == [
            (date(2026, 9, 24), date(2026, 10, 2))]


def test_empty_early_year_does_not_block_later_year(tmp_path):
    db, provider, collector = setup(tmp_path)
    provider.bars.side_effect = [[], [bar()]]
    collector.collect_source(provider, ["industry"], date(2025, 1, 1), DAY, datasets=("daily",))
    assert provider.bars.call_count == 2
    db.save_bars.assert_called_once()
    assert db.save_bars.call_args.args[2] == date(2026, 1, 1)
    assert db.record_status.call_args.args[2] == "PARTIAL"


def test_database_failure_is_written_locally_before_status_write(tmp_path):
    db, _, collector = setup(tmp_path)
    db.record_status.side_effect = RuntimeError("database unavailable")
    with pytest.raises(RuntimeError):
        collector.failure(BOARD, "daily", RuntimeError("hidden connection string"))
    text = (tmp_path / "status.json").read_text(encoding="utf-8")
    assert "status_write_error" in text
    assert "hidden connection string" not in text


def test_terminal_stop_is_published_before_releasing_file_lock(tmp_path):
    _, _, collector = setup(tmp_path)
    lock_path = str(tmp_path / "collector.lock")
    def event(kind):
        assert kind == "run_stopped"
        assert collector.state["status"] == "STOPPED"
        with pytest.raises(Timeout):
            with FileLock(lock_path, timeout=0):
                pass
    collector.event = event
    with pytest.raises(StopRequested):
        with FileLock(lock_path), terminal_state(collector):
            raise StopRequested()


def test_stop_between_pages_prevents_next_network_request(tmp_path, monkeypatch):
    _, _, collector = setup(tmp_path)
    network = Mock(return_value=(b"{}", "r1"))
    monkeypatch.setattr(Transport, "get", network)
    transport = CheckedTransport(tmp_path, check_stop=collector.check_stop)
    try:
        transport.get("https://example.invalid")
        collector.stop_path.touch()
        with pytest.raises(StopRequested):
            transport.get("https://example.invalid")
        assert network.call_count == 1
    finally:
        transport.close()


def test_status_replacement_retries_transient_windows_reader(tmp_path, monkeypatch):
    from pathlib import Path
    import json
    replace = Path.replace
    calls = []
    def busy_once(self, target):
        calls.append(self)
        if len(calls) == 1:
            raise PermissionError("temporary sharing violation")
        return replace(self, target)
    monkeypatch.setattr(Path, "replace", busy_once)
    monkeypatch.setattr("stock_ingest.board_cli.time.sleep", lambda _: None)
    path = tmp_path / "status.json"
    write_status(path, {"status": "STOPPED"})
    assert json.loads(path.read_text())["status"] == "STOPPED"
    assert len(calls) == 2


def test_official_close_fills_a_real_missing_date_without_manufacturing_ohlc(tmp_path):
    _, provider, collector = setup(tmp_path)
    missing_day = date(2026, 9, 29)
    provider.close_observations = Mock(return_value=[
        {"trade_date": missing_day, "close": Decimal("95"), "raw_ids": ["official-missing"]},
        {"trade_date": DAY, "close": Decimal("100"), "raw_ids": ["official-existing"]}])
    rows = collector.verify(provider, BOARD, [bar()], missing_day, DAY)
    assert len(rows) == 2
    filled, original = rows
    assert filled["trade_date"] == missing_day and filled["close"] == Decimal("95")
    assert all(filled[field] is None for field in ("open", "high", "low", "amount", "volume"))
    assert filled["raw_ids"] == ["official-missing"]
    assert filled["quality"]["close_status"] == "single_source"
    assert filled["quality"]["close_only"] is True
    assert filled["quality"]["missing_channels"] == ["eastmoney_official"]
    assert original["open"] == Decimal("100")
    assert original["quality"]["close_status"] == "publisher_consistent"


def verification_channel(**changes):
    return SimpleNamespace(source="eastmoney", channel="independent_supplier", source_family="other_supplier",
                           TYPES={"industry": "industry"}, bars=Mock(**changes))


def test_failed_independent_channel_keeps_official_check_and_does_not_claim_cross_source(tmp_path):
    _, provider, collector = setup(tmp_path)
    peer = verification_channel(side_effect=SourceError("unavailable", "failed-raw", 503))
    provider.verification_channels = [peer]
    provider.close_observations = Mock(return_value=[{"trade_date": DAY, "close": Decimal("100"), "raw_ids": ["observer"]}])
    row = collector.verify(provider, BOARD, [bar()], DAY, DAY)[0]
    provider.close_observations.assert_called_once()
    assert row["quality"]["close_status"] == "publisher_consistent"
    assert row["quality"]["independent_family_count"] == 1
    assert row["quality"]["invalid_channels"] == {"independent_supplier": "channel_failed"}
    assert collector.source_status("eastmoney")[0] == "PARTIAL"


def test_every_failed_check_preserves_original_and_single_source_status(tmp_path):
    _, provider, collector = setup(tmp_path)
    provider.verification_channels = [verification_channel(side_effect=SourceError("unavailable"))]
    provider.close_observations = Mock(side_effect=SourceError("unavailable"))
    rows = collector.verify(provider, BOARD, [bar()], DAY, DAY)
    assert len(rows) == 1
    assert rows[0]["quality"]["close_status"] == "single_source"
    assert len(rows[0]["quality"]["invalid_channels"]) == 2


@pytest.mark.parametrize("bad_row", [
    {"trade_date": date(2026, 9, 29), "close": Decimal("0"), "raw_ids": ["r"]},
    {"trade_date": date(2026, 9, 29), "close": Decimal("NaN"), "raw_ids": ["r"]},
    {"trade_date": date(2026, 9, 29), "close": Decimal("95"), "raw_ids": []},
    {"trade_date": date(2026, 9, 29), "close": Decimal("95"), "raw_ids": ["r"], "code": "BK9999"},
    {"trade_date": "2026-09-29", "close": Decimal("95"), "raw_ids": ["r"]},
    {"trade_date": date(2026, 9, 28), "close": Decimal("95"), "raw_ids": ["r"]},
])
def test_invalid_official_observations_never_fill_missing_dates(tmp_path, bad_row):
    _, provider, collector = setup(tmp_path)
    provider.close_observations = Mock(return_value=[bad_row])
    rows = collector.verify(provider, BOARD, [bar()], date(2026, 9, 29), DAY)
    assert len(rows) == 1
    assert rows[0]["quality"]["close_status"] == "single_source"
    assert rows[0]["quality"]["invalid_channels"] == {"eastmoney_analysis": "channel_failed"}


def test_duplicate_observation_dates_and_other_publisher_channel_cannot_vote(tmp_path):
    _, provider, collector = setup(tmp_path)
    observed = {"trade_date": DAY, "close": Decimal("100"), "raw_ids": ["r"]}
    provider.close_observations = Mock(return_value=[observed, observed])
    peer = verification_channel(return_value=[observed])
    peer.source = "shenwan"
    provider.verification_channels = [peer]
    row = collector.verify(provider, BOARD, [bar()], DAY, DAY)[0]
    assert row["quality"]["close_status"] == "single_source"
    peer.bars.assert_not_called()


def test_real_missing_close_can_be_checked_against_an_independent_channel(tmp_path):
    _, provider, collector = setup(tmp_path)
    missing_day = date(2026, 9, 29)
    missing = {"trade_date": missing_day, "close": Decimal("95"), "raw_ids": ["official"]}
    provider.close_observations = Mock(return_value=[missing])
    provider.verification_channels = [verification_channel(return_value=[{**missing, "raw_ids": ["peer"]}])]
    rows = collector.verify(provider, BOARD, [bar()], missing_day, DAY)
    assert rows[0]["quality"]["close_status"] == "cross_source_verified"
    assert rows[0]["quality"]["close_only"] is True
    assert rows[0]["raw_ids"] == ["official"]
    assert rows[1]["quality"]["close_status"] == "single_source"


def test_close_disagreement_is_retained_and_marks_source_partial(tmp_path):
    _, provider, collector = setup(tmp_path)
    provider.verification_channels = [verification_channel(return_value=[{**bar("101"), "raw_ids": ["peer"]}])]
    row = collector.verify(provider, BOARD, [bar()], DAY, DAY)[0]
    assert row["close"] == Decimal("100")
    assert row["quality"]["close_status"] == "conflict"
    assert collector.source_status("eastmoney")[0] == "PARTIAL"


def test_http_rejection_opens_verification_and_catalog_circuits_without_retry(tmp_path):
    db, provider, collector = setup(tmp_path)
    collector.attempts = 3
    peer = verification_channel(side_effect=SourceError("denied", http_status=403))
    provider.verification_channels = [peer]
    collector.verify(provider, BOARD, [bar()], DAY, DAY)
    collector.verify(provider, BOARD, [bar()], DAY, DAY)
    assert peer.bars.call_count == 1
    provider.catalog.side_effect = SourceError("denied", http_status=429)
    collector.collect_source(provider, ["industry", "concept"], DAY, DAY, datasets=("catalog",))
    assert provider.catalog.call_count == 1
    assert any(call.args[2] == "PARTIAL" and call.args[0]["board_type"] == "concept"
               for call in db.record_status.call_args_list)


def test_daily_access_rejection_stops_remaining_years_and_boards(tmp_path):
    db, provider, collector = setup(tmp_path)
    collector.attempts = 3
    db.list_boards.return_value = [BOARD, {**BOARD, "code": "BK0420"}]
    provider.bars.side_effect = SourceError("denied", http_status=401)
    collector.collect_source(provider, ["industry"], date(2025, 1, 1), DAY, datasets=("daily",))
    assert provider.bars.call_count == 1
    db.save_bars.assert_not_called()


def test_partial_catalog_and_unavailable_members_affect_source_summary(tmp_path):
    db, provider, collector = setup(tmp_path)
    provider.catalog_coverage = {"industry": {"complete": False, "mapped_count": 1}}
    provider.supports_members = False
    collector.collect_source(provider, ["industry"], DAY, DAY, datasets=("catalog", "members"))
    assert collector.source_status("eastmoney") == ("PARTIAL", {"error_count": 0, "incomplete_count": 2})
    db.upsert_catalog.assert_called_once()
    db.save_members.assert_not_called()


def cli_environment(tmp_path, monkeypatch, *, source="eastmoney", settings=None):
    import stock_ingest.board_cli as cli
    settings = {"board_sources": [source], **(settings or {})}
    path = tmp_path / "config.json"
    path.write_text(json.dumps(settings), encoding="utf-8")
    cfg = SimpleNamespace(database_dsn="unused", data_dir=tmp_path / "data", start_date=DAY,
        publication_cutoff=lambda: DAY, source_attempts=1, consecutive_failure_limit=2,
        request_timeout_seconds=5, http_proxy_mode="system")
    db = Mock()
    db.summary.return_value = {"indices": 1}
    db.advisory_lock.return_value = nullcontext()
    db.list_boards.return_value = [{**BOARD, "source": source}]
    transport = Mock()
    provider = Mock(source=source, channel=f"{source}_official", catalog_coverage={},
                    close_observations=None, verification_channels=[])
    provider.catalog.return_value = [{**BOARD, "source": source}]
    monkeypatch.setattr(cli.Config, "load", lambda _: cfg)
    monkeypatch.setattr(cli, "BoardDatabase", lambda _: db)
    monkeypatch.setattr(cli.truststore, "inject_into_ssl", lambda: None)
    monkeypatch.setattr(cli, "CheckedTransport", lambda *a, **k: transport)
    monkeypatch.setattr(cli, "EastmoneyBoards", lambda _: provider)
    monkeypatch.setattr(cli, "ensure_board_calendar", lambda *a: None)
    return cli, path, db, transport, provider


def test_partial_catalog_propagates_to_run_status_source_status_and_exit_code(tmp_path, monkeypatch):
    cli, path, db, transport, provider = cli_environment(tmp_path, monkeypatch)
    provider.catalog_coverage = {"industry": {"complete": False, "mapped_count": 1}}
    result = cli.main(["--config", str(path), "collect", "--types", "industry", "--datasets", "catalog"])
    assert result == 2
    status = json.loads((tmp_path / "data/sectors/status.json").read_text())
    assert status["status"] == "PARTIAL"
    assert status["errors"] == [] and status["incomplete"]
    source = [call for call in db.record_status.call_args_list if call.args[1] == "source"]
    assert source[-1].args[2] == "PARTIAL"
    db.close.assert_called_once()
    transport.close.assert_called_once()


def test_extra_catalog_failure_does_not_prevent_main_catalog(tmp_path, monkeypatch):
    from stock_ingest import board_ths_public
    cli, path, db, transport, provider = cli_environment(tmp_path, monkeypatch, source="ths",
        settings={"board_ths_extra_industry_codes": ["884312"]})
    monkeypatch.setattr(board_ths_public, "ThsPublicBoards", lambda _: provider)
    provider.extra_catalog.side_effect = SourceError("temporary error", http_status=502)
    result = cli.main(["--config", str(path), "collect", "--types", "industry", "--datasets", "catalog"])
    assert result == 2
    provider.catalog.assert_called_once_with("industry")
    db.upsert_catalog.assert_called_once()
    assert any(call.args[1:3] == ("catalog_extra", "FAILED") for call in db.record_status.call_args_list)
    assert any(call.args[1:3] == ("source", "PARTIAL") for call in db.record_status.call_args_list)
    db.close.assert_called_once()
    transport.close.assert_called_once()


@pytest.mark.parametrize("command", ["status", "init-db"])
@pytest.mark.parametrize("fail", [False, True])
def test_database_is_closed_for_non_collect_commands_even_on_failure(tmp_path, monkeypatch, command, fail):
    cli, path, db, _, _ = cli_environment(tmp_path, monkeypatch)
    if fail:
        getattr(db, "summary" if command == "status" else "init_schema").side_effect = RuntimeError("test")
        with pytest.raises(RuntimeError):
            cli.main(["--config", str(path), command])
    else:
        assert cli.main(["--config", str(path), command]) == 0
    db.close.assert_called_once()


def test_database_is_closed_after_invalid_options_and_collect_stop(tmp_path, monkeypatch):
    cli, path, db, transport, provider = cli_environment(tmp_path, monkeypatch)
    with pytest.raises(ValueError):
        cli.main(["--config", str(path), "collect", "--sources", "unknown"])
    db.close.assert_called_once()
    db.reset_mock()
    provider.catalog.side_effect = StopRequested()
    assert cli.main(["--config", str(path), "collect", "--types", "industry", "--datasets", "catalog"]) == 130
    db.close.assert_called_once()
    transport.close.assert_called_once()


def test_database_is_closed_after_collect_failure_and_file_lock_rejection(tmp_path, monkeypatch):
    cli, path, db, _, _ = cli_environment(tmp_path, monkeypatch)
    db.init_schema.side_effect = RuntimeError("test")
    assert cli.main(["--config", str(path), "collect", "--datasets", "catalog"]) == 1
    db.close.assert_called_once()
    db.reset_mock()
    data_dir = tmp_path / "data/sectors"
    with FileLock(str(data_dir / "collector.lock")):
        assert cli.main(["--config", str(path), "collect", "--datasets", "catalog"]) == 1
    db.close.assert_called_once()
