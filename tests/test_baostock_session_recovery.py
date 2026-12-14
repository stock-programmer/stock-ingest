"""Offline expired-session recovery, pacing, archive and pagination boundaries."""
from datetime import date
from types import SimpleNamespace

import pytest

import stock_ingest.providers as providers
from stock_ingest.providers import BaoStockProvider, ProviderError
from stock_ingest.qfq_baostock import BaoStockQfqProvider


START, END = date(2026, 10, 8), date(2026, 10, 9)
SYMBOL = "sh.600001"
QUERY = "query_history_k_data_plus"


@pytest.fixture
def sdk(monkeypatch):
    constants = SimpleNamespace(MESSAGE_HEADER_LENGTH=21, COMPRESSED_MESSAGE_TYPE_TUPLE=("96",),
                                BAOSTOCK_SERVER_IP="unused.test", BAOSTOCK_SERVER_PORT=10030)
    context = SimpleNamespace(default_socket="original-socket")
    original_send = lambda *_: pytest.fail("SDK must not bypass the shared Transport")
    original_connect = lambda *_: pytest.fail("SDK must not bypass the bounded socket")
    socket_util = SimpleNamespace(send_msg=original_send,
                                  SocketUtil=type("SDKSocket", (), {"connect": original_connect}))
    state = SimpleNamespace(queries=0, logins=0, sockets=[], calls=[], archive={}, query_codes=[],
                            page_codes=[], login_code="0", logout_code="0")

    def send(method, page="1", code="0"):
        state.wire = f'{method}:page={page}:error={code}'
        socket_util.send_msg("x" * 21 + f"{method}\x01anonymous\x01{page}\x012000")

    def login():
        state.logins += 1
        socket_util.SocketUtil().connect("0")
        send("login", code=state.login_code)
        return SimpleNamespace(error_code=state.login_code, error_msg="login failure")

    def query(symbol, fields, **kwargs):
        assert symbol == SYMBOL
        state.queries += 1
        query_index = state.queries - 1
        code = state.query_codes[query_index] if query_index < len(state.query_codes) else "0"
        send(QUERY, code=code)

        class Result:
            error_code = code
            error_msg = "session not logged in" if code == "10001001" else "query failure"

            def __init__(self):
                self.fields = fields.split(",")
                self.index = 0

            def next(self):
                self.index += 1
                if self.index == 2:
                    self.error_code = (state.page_codes[query_index]
                                       if query_index < len(state.page_codes) else "0")
                    self.error_msg = "page session not logged in"
                    send(QUERY, "2", self.error_code)
                    if self.error_code != "0":
                        return False
                return self.index <= 2

            def get_row_data(self):
                # Each request has distinct values: a resumed query must not
                # reuse page-one rows returned by the expired query.
                price = str(10 + query_index)
                row = dict(date=str(START if self.index == 1 else END), code=SYMBOL,
                           open=price, high=price, low=price, close=price,
                           volume="0", amount="0", adjustflag=kwargs["adjustflag"], tradestatus="0")
                return [row[field] for field in self.fields]

        return Result()

    def logout():
        send("logout", code=state.logout_code)
        return SimpleNamespace(error_code=state.logout_code, error_msg="logout failure")

    fake_sdk = SimpleNamespace(login=login, query_history_k_data_plus=query, logout=logout)
    modules = {"baostock": fake_sdk, "baostock.util.socketutil": socket_util,
               "baostock.common.context": context, "baostock.common.contants": constants}
    original_import = providers.importlib.import_module
    monkeypatch.setattr(providers.importlib, "import_module", lambda name:
                        modules[name] if name in modules else original_import(name))

    def connect(*args, **kwargs):
        assert kwargs["timeout"] > 0
        sock = SimpleNamespace(closed=False)
        sock.close = lambda: setattr(sock, "closed", True)
        state.sockets.append(sock)
        return sock

    monkeypatch.setattr(providers.socket, "create_connection", connect)
    monkeypatch.setattr(providers, "_read_baostock_wire", lambda *_: {"decoded": state.wire})

    class Transport:
        timeout_seconds = 1

        def call(self, source, operation, params, fn):
            state.calls.append((source, operation, dict(params)))
            raw_id = f"raw-{len(state.calls)}"
            state.archive[raw_id] = fn()
            return state.archive[raw_id], raw_id

    state.transport = Transport()
    state.assert_restored = lambda: (
        socket_util.send_msg is original_send and socket_util.SocketUtil.connect is original_connect
        and context.default_socket == "original-socket")
    return state


@pytest.mark.parametrize("provider_type", [BaoStockProvider, BaoStockQfqProvider])
def test_expired_session_relogs_once_and_retains_suspension_and_archive(sdk, provider_type):
    sdk.query_codes = ["10001001", "0"]
    provider = provider_type(sdk.transport)
    batch = provider.fetch(SYMBOL, START, END)
    assert sdk.logins == 2 and sdk.queries == 2
    assert [call[1] for call in sdk.calls] == ["login", QUERY, "login", QUERY, QUERY]
    assert batch.raw_ids == [f"raw-{n}" for n in range(1, 6)]
    assert "error=10001001" in sdk.archive["raw-2"]["decoded"]
    assert len(sdk.sockets) == 2 and sdk.sockets[0].closed and not sdk.sockets[1].closed
    if provider_type is BaoStockProvider:
        assert len(batch.bars) == 2 and all(bar.is_trading is False for bar in batch.bars)
    else:
        assert not batch.bars and batch.metadata["suspended_dates"] == [str(START), str(END)]
    assert sdk.assert_restored()


def test_expiration_on_second_page_restarts_whole_operation(sdk):
    sdk.page_codes = ["10001001", "0"]
    provider = BaoStockProvider(sdk.transport)
    batch = provider.fetch(SYMBOL, START, END)
    assert sdk.queries == sdk.logins == 2
    assert [str(bar.open) for bar in batch.bars] == ["11", "11"]
    assert batch.raw_ids == [f"raw-{n}" for n in range(1, 7)]
    assert "page=2:error=10001001" in sdk.archive["raw-3"]["decoded"]
    assert [call[2].get("page") for call in sdk.calls if call[1] == QUERY] == ["1", "2", "1", "2"]
    assert sdk.assert_restored()


def test_reused_provider_session_renews_without_extra_initial_login(sdk):
    provider = BaoStockProvider(sdk.transport)
    provider.fetch(SYMBOL, START, END)
    sdk.query_codes = ["0", "10001001", "0"]
    batch = provider.fetch(SYMBOL, START, END)
    assert sdk.logins == 2 and sdk.queries == 3
    assert [call[1] for call in sdk.calls][3:] == [QUERY, "login", QUERY, QUERY]
    assert batch.raw_ids == [f"raw-{n}" for n in range(4, 8)]


@pytest.mark.parametrize("phase", ["query", "page"])
def test_repeated_expiration_is_bounded_and_keeps_all_failure_evidence(sdk, phase):
    setattr(sdk, "query_codes" if phase == "query" else "page_codes", ["10001001", "10001001"])
    provider = BaoStockProvider(sdk.transport)
    with pytest.raises(ProviderError, match="10001001"):
        provider.fetch(SYMBOL, START, END)
    assert sdk.logins == sdk.queries == 2
    assert provider.last_raw_ids == list(sdk.archive)
    assert len(provider.last_raw_ids) == (4 if phase == "query" else 6)
    assert all(sock.closed for sock in sdk.sockets)
    assert not provider._logged_in and provider._socket is None
    assert sdk.assert_restored()


@pytest.mark.parametrize("code", ["10002007", "10001002", "different"])
def test_other_sdk_errors_do_not_trigger_reauthentication(sdk, code):
    sdk.query_codes = [code]
    provider = BaoStockProvider(sdk.transport)
    with pytest.raises(ProviderError, match=code):
        provider.fetch(SYMBOL, START, END)
    assert sdk.logins == sdk.queries == 1
    assert provider.last_raw_ids == ["raw-1", "raw-2"]
    assert sdk.assert_restored()


def test_login_failure_is_not_retried(sdk):
    sdk.login_code = "10001001"
    provider = BaoStockProvider(sdk.transport)
    with pytest.raises(ProviderError, match="10001001"):
        provider.fetch(SYMBOL, START, END)
    assert sdk.logins == 1 and sdk.queries == 0
    assert provider.last_raw_ids == ["raw-1"]
    assert sdk.assert_restored()


def test_logout_does_not_start_a_new_session(sdk):
    provider = BaoStockProvider(sdk.transport)
    provider.fetch(SYMBOL, START, END)
    sdk.logout_code = "10001001"
    with pytest.raises(ProviderError, match="10001001"):
        provider.close()
    assert sdk.logins == 1
    assert [call[1] for call in sdk.calls] == ["login", QUERY, QUERY, "logout"]
    assert provider.last_raw_ids == ["raw-4"]
    assert not provider._logged_in and provider._socket is None
    assert sdk.assert_restored()
