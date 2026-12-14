"""New listings through metadata sync, collection and publication validation.

Only source responses and storage I/O are faked. Checkpoint selection, listing
date filtering, two-source verification and the publication guard are real.
No PostgreSQL connection or external market request is permitted.
"""
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from stock_ingest import cli
from stock_ingest.config import Config
from stock_ingest.models import Bar, Batch, Industry, Security
from stock_ingest.storage import Database
from stock_ingest.transport import Transport
from stock_ingest.validation import verify


FLOOR = date(2026, 6, 1)
IPO = date(2026, 6, 3)
NEXT = date(2026, 6, 4)
DAYS = [FLOOR, date(2026, 6, 2), IPO, NEXT]
OLD = Security("sh.600001", "existing", listed_date=date(2000, 1, 1))
NEW = Security("sz.001999", "new listing", listed_date=IPO, source="official-fixture")


def bar(day):
    return Bar(day, Decimal("10"), Decimal("12"), Decimal("9"), Decimal("11"),
               Decimal("1000"), Decimal("11000"), True)


def batch(source, security, start, end):
    return Batch(source, security.symbol,
                 [bar(day) for day in DAYS if start <= day <= end and day >= security.listed_date],
                 [f"raw-{source}-{security.symbol}-{end}"],
                 {"adjustment": "unadjusted", "source_family": source,
                  "volume_resolution": "1", "amount_resolution": "1"})


class MemoryDatabase(Database):
    """Use production checkpoint reads and save_result, replacing only I/O."""

    def __init__(self):
        super().__init__("invalid-do-not-connect")
        self.securities, self.industries, self.daily, self.checkpoints = {}, {}, {}, {}
        self.saved, self.runs, self.selections = [], [], []

    def sync_security_snapshot(self, rows):
        self.securities = {row.symbol: row for row in rows}

    def upsert_industries(self, rows):
        self.industries.update({row.symbol: row.status for row in rows})

    def get_securities(self, symbols=None):
        self.selections.append(symbols)
        return [security for symbol, security in sorted(self.securities.items())
                if symbols is None or symbol in symbols]

    def get_industry_status(self, symbols):
        return {symbol: self.industries[symbol] for symbol in symbols}

    @contextmanager
    def _connection(self):
        yield self

    def execute(self, statement, params):
        query = " ".join(statement.split())
        rows = list(self.checkpoints.values())
        if query.startswith("SELECT symbol, start_date, end_date, status FROM task_checkpoint"):
            symbols, floor = params
            rows = sorted((row for row in rows if row["symbol"] in symbols and row["end_date"] >= floor),
                          key=lambda row: (row["symbol"], row["start_date"], row["end_date"]))
        elif query.startswith("SELECT symbol FROM task_checkpoint"):
            start, end, symbols = params
            rows = [row for row in rows if row["symbol"] in symbols and row["start_date"] == start
                    and row["end_date"] == end and row["status"] == "VERIFIED"]
        else:
            raise AssertionError(f"Unexpected SQL in no-connection fixture: {query}")
        return SimpleNamespace(fetchall=lambda: rows)

    def _persist_result(self, run_id, symbol, batches, result, start, end, complete, witnesses, *, multi):
        # The production save_result has already audited both witnesses and
        # all publication values. These assertions make the fake commit strict.
        assert complete and not multi
        assert all(len(pair) == 2 and pair[0] != pair[1] for pair in witnesses.values())
        self.saved.append((symbol, deepcopy(result), start, end))
        for row in result.verified:
            self.daily[(symbol, row.date)] = row
        self.checkpoints[(symbol, start, end)] = {
            "symbol": symbol, "start_date": start, "end_date": end, "status": "VERIFIED"}

    def start_run(self, *args):
        self.runs.append({})
        return f"listing-run-{len(self.runs)}"

    def finish_run(self, run_id, status, summary):
        self.runs[-1] = {"status": status, "summary": deepcopy(summary)}

    def get_summary(self, run_id):
        return self.runs[-1]


@pytest.fixture
def listing_scenario(tmp_path, monkeypatch):
    db = MemoryDatabase()
    config = Config(tmp_path, FLOOR, "invalid-do-not-connect", tmp_path)
    transport = Transport(tmp_path)
    snapshot, calls, events = [OLD], [], []
    state = {"time": "2026-06-03T03:00:00+08:00", "industry": "mapped"}

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(state["time"]).astimezone(tz)

    def securities(transport):
        transport.archive("official-fixture", "master", {}, repr(snapshot).encode())
        return list(snapshot)

    def industries(transport, symbols, as_of):
        transport.archive("official-fixture", "industry", {}, b"classification-fixture")
        return [Industry(symbol, as_of, status=state["industry"] if symbol == NEW.symbol else "mapped")
                for symbol in symbols]

    def fetch(transport, provider, symbol, start, end, attempts):
        calls.append((symbol, provider.source, start, end))
        return batch(provider.source, db.securities[symbol], start, end), [], None

    def no_network(*args, **kwargs):
        raise AssertionError("New-listing regression must not use the network")

    monkeypatch.setattr(cli, "datetime", Clock)
    monkeypatch.setattr(cli, "fetch_securities", securities)
    monkeypatch.setattr(cli, "fetch_industries", industries)
    monkeypatch.setattr(cli, "fetch_source", fetch)
    monkeypatch.setattr(cli, "trading_calendar", lambda config, transport, bao, start, end:
                        [day for day in DAYS if start <= day <= end])
    monkeypatch.setattr(cli, "emit", lambda event, **fields: events.append({"event": event, **fields}))
    monkeypatch.setattr(Transport, "get", no_network)
    monkeypatch.setattr(Transport, "post", no_network)
    for name, source in [("BaoStockProvider", "baostock"), ("TencentProvider", "tencent"),
                         ("SinaProvider", "sina"), ("SohuProvider", "sohu"),
                         ("EastMoneyProvider", "eastmoney")]:
        monkeypatch.setattr(cli, name, lambda *_, source=source:
                            SimpleNamespace(source=source, last_raw_ids=[], close=lambda: None))

    cli.sync_metadata_if_due(config, db, transport)
    assert set(db.securities) == {OLD.symbol}
    sources = [batch(source, OLD, FLOOR, IPO) for source in ("baostock", "tencent")]
    db.save_result("seed", OLD.symbol, *sources, verify(OLD, *sources, DAYS, FLOOR, IPO), FLOOR, IPO)
    db.saved.clear()
    snapshot.append(NEW)
    state["time"] = "2026-06-03T20:00:00+08:00"

    def collect(end=IPO):
        cli.sync_metadata_if_due(config, db, transport)
        return cli.collect(config, db, transport, SimpleNamespace(
            symbols=None, start=None, end=end, refresh=False))

    return SimpleNamespace(db=db, calls=calls, events=events, state=state, collect=collect)


@pytest.mark.parametrize("industry", ["mapped", "unmapped"])
def test_evening_universe_addition_publishes_first_session_without_prelisting_gaps(listing_scenario, industry):
    scenario = listing_scenario
    scenario.state["industry"] = industry
    assert scenario.collect() == (0 if industry == "mapped" else 2)
    assert scenario.db.selections == [None]  # Full market reads the updated master.
    assert scenario.db.securities[NEW.symbol] == NEW
    assert [(symbol, source) for symbol, source, *_ in scenario.calls] == [
        (NEW.symbol, "tencent"), (NEW.symbol, "sina")]
    symbol, result, start, end = scenario.db.saved[0]
    assert (symbol, start, end) == (NEW.symbol, FLOOR, IPO)
    assert result.expected_dates == result.checked_dates == [IPO]
    assert not result.issues
    assert scenario.db.daily[(NEW.symbol, IPO)] == bar(IPO)
    assert scenario.db.next_start_dates([NEW.symbol], FLOOR) == {NEW.symbol: NEXT}
    assert any(event["event"] == "security_skipped" and event["symbol"] == OLD.symbol
               for event in scenario.events)
    run = scenario.db.runs[-1]
    assert run["summary"]["verified_rows"] == 1
    assert run["summary"]["skipped"] == 1
    if industry == "unmapped":
        assert run["status"] == "incomplete"
        assert run["summary"]["industry_pending"] == {NEW.symbol: "unmapped"}
        assert run["summary"]["stop_reason"] == "pending_data_review"
        assert run["summary"]["restartable"] is False
    else:
        assert run["status"] == "completed"


def test_next_day_collects_only_new_dates_and_same_scope_replay_makes_no_requests(listing_scenario):
    scenario = listing_scenario
    assert scenario.collect() == 0
    scenario.calls.clear()
    scenario.db.saved.clear()
    scenario.state["time"] = "2026-06-04T20:00:00+08:00"
    assert scenario.collect(NEXT) == 0
    assert len(scenario.calls) == 4  # Two independent sources for each security.
    assert all((start, end) == (NEXT, NEXT) for _, _, start, end in scenario.calls)
    assert all(result.expected_dates == [NEXT] for _, result, *_ in scenario.db.saved)
    assert {day for symbol, day in scenario.db.daily if symbol == NEW.symbol} == {IPO, NEXT}
    before = deepcopy((scenario.db.daily, scenario.db.checkpoints))
    scenario.calls.clear()
    assert scenario.collect(NEXT) == 0
    assert scenario.calls == []
    assert (scenario.db.daily, scenario.db.checkpoints) == before
    assert scenario.db.runs[-1]["summary"]["skipped"] == 2
