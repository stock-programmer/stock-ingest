import pytest

from stock_ingest.transport import RequestGate, SourceError, Transport


def test_pacing_after_success_and_failure():
    events = []
    gate = RequestGate(1, sleep=lambda value: events.append(("sleep", value)))
    gate.run(lambda: events.append("success"))
    def fail():
        events.append("failure")
        raise RuntimeError("broken")
    with pytest.raises(RuntimeError):
        gate.run(fail)
    assert events == ["success", ("sleep", 1), "failure", ("sleep", 1)]


def test_failed_call_archives_failure_and_success_has_hash(tmp_path):
    import hashlib
    import json
    t = Transport(tmp_path)
    t.gate.sleep = lambda _: None
    result, raw_id = t.call("test", "query", {"symbol": "sh.600519"}, lambda: {"rows": []})
    meta = json.loads((t.raw_dir / f"{raw_id}.json").read_text())
    assert meta["sha256"] == hashlib.sha256((t.raw_dir / f"{raw_id}.bin").read_bytes()).hexdigest()
    with pytest.raises(SourceError) as error:
        t.call("test", "query", {}, lambda: 1/0)
    assert (t.raw_dir / f"{error.value.raw_id}.json").exists()


def test_redirect_hops_are_each_paced_and_archived(tmp_path):
    from types import SimpleNamespace
    events = []
    t = Transport(tmp_path)
    t.gate.sleep = lambda seconds: events.append(("sleep", seconds))
    responses = iter([
        SimpleNamespace(status_code=302, url="https://example.test/a", content=b"redirect",
                        headers={"Location": "/b"}),
        SimpleNamespace(status_code=200, url="https://example.test/b", content=b"data", headers={})])
    def request(method, url, **kwargs):
        assert kwargs["allow_redirects"] is False
        events.append(("request", url))
        return next(responses)
    t.session.request = request
    body, raw_id = t.get("https://example.test/a")
    assert body == b"data" and len(t.raw_ids) == 2
    assert events == [("request", "https://example.test/a"), ("sleep", 1),
                      ("request", "https://example.test/b"), ("sleep", 1)]


def test_partial_protocol_error_preserves_received_wire(tmp_path):
    t = Transport(tmp_path)
    t.gate.sleep = lambda _: None
    def fail():
        error = ValueError("truncated")
        error.raw_body = b"partial-wire"
        raise error
    with pytest.raises(SourceError) as caught:
        t.call("baostock", "daily", {}, fail)
    assert (t.raw_dir / f"{caught.value.raw_id}.bin").read_bytes() == b"partial-wire"
