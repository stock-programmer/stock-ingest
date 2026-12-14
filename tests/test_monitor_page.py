"""Verify dashboard scopes and independent task/daemon state with a local DOM."""
from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import subprocess

import pytest


NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="Node.js required for dashboard JavaScript")
PAGE = Path(__file__).resolve().parents[1] / "src" / "stock_ingest" / "monitor.html"


def render_snapshots(*snapshots, clocks=None):
    page = PAGE.read_text(encoding="utf-8")
    script = re.search(r"<script>(.*?)</script>", page, re.S).group(1)
    ids = re.findall(r'\bid="([^"]+)"', page)
    assert len(ids) == len(set(ids)), "Dashboard element IDs must be unique"
    harness = r'''
function testElement() {
  return {textContent:"", hidden:false, dataset:{}, style:{}, attributes:{}, children:[],
    addEventListener(){},
    setAttribute(name,value){this.attributes[name]=value;},
    removeAttribute(name){delete this.attributes[name];},
    replaceChildren(){this.children=[];}, append(item){this.children.push(item);},
    get childElementCount(){return this.children.length;}};
}
const testNodes = new Map(ELEMENT_IDS.map(id => [id, testElement()]));
global.document = {getElementById(id){
  if(!testNodes.has(id)) throw new Error("Missing page element: " + id);
  return testNodes.get(id);
}, createElement:testElement, addEventListener(){}};
global.window = {addEventListener(){}};
global.setTimeout = () => 0;
global.setInterval = () => 0;
global.clearTimeout = () => {};
global.fetch = () => new Promise(() => {});
'''.replace("ELEMENT_IDS", json.dumps(ids))
    harness += script + "\nconst snapshots = " + json.dumps(snapshots) + ";\n"
    harness += "const testClocks = " + json.dumps(clocks) + ";\n"
    harness += """console.log(JSON.stringify(snapshots.map((data, index) => {
      if (testClocks) Date.now = () => testClocks[index].now;
      lastReceivedAt = testClocks ? testClocks[index].received_at : Date.now();
      lastSnapshot = data;
      render(data);
      return JSON.parse(JSON.stringify(Object.fromEntries(testNodes)));
    })));"""
    result = subprocess.run([NODE, "-e", harness], text=True, encoding="utf-8",
                            capture_output=True, timeout=15)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def snapshot(**overrides):
    return {
        "state": "running", "selection": "subset",
        "processes": {"collector": True, "supervisor": True},
        "overall": {"available": True, "start": "2021-01-01", "end": "2026-09-30",
                    "total": 1000, "visited": 1000, "percent": 100, "verified": 800,
                    "pending": 200, "observed_at": "2026-10-02T00:00:00Z"},
        "progress": {"position": 10, "total": 100, "percent": 10,
                     "processed": 8, "skipped": 2, "verified_rows": 321,
                     "symbols_with_errors": 3, "errors": 4, "warnings": 5},
        "notices": [], "recent": [], **overrides,
    }


def test_global_progress_is_preserved_while_subset_round_restarts():
    first, second = render_snapshots(snapshot(), snapshot(progress={"position": 1, "total": 20, "percent": 5}))
    for nodes in (first, second):
        assert nodes["percent"]["textContent"] == "100.0%"
        assert nodes["position"]["textContent"] == "1,000"
        assert nodes["total"]["textContent"] == "1,000"
        assert nodes["overall-verified"]["textContent"] == "800"
        assert nodes["overall-pending"]["textContent"] == "200"
        assert nodes["progress"]["attributes"]["aria-valuenow"] == "100"
        assert nodes["round-heading"]["textContent"] == "本轮定向补采进度"
    assert first["round-percent"]["textContent"] == "10.0%"
    assert first["round-position"]["textContent"] == "10"
    assert first["round-total"]["textContent"] == "100"
    assert first["processed"]["textContent"] == "8"
    assert first["skipped"]["textContent"] == "2"
    assert first["verified-rows"]["textContent"] == "321"
    assert second["round-percent"]["textContent"] == "5.0%"
    assert first["overall-range"]["textContent"] == "统计范围：2021-01-01 至 2026-09-30"


@pytest.mark.parametrize("overall", [None, {"available": False, "percent": 100, "visited": 1000,
                                          "total": 1000, "verified": 1000, "pending": 0,
                                          "error": "统计存储暂不可用"}])
def test_unavailable_global_data_clears_prior_values_and_never_uses_round_completion(overall):
    _, nodes = render_snapshots(snapshot(), snapshot(overall=overall, state="completed",
                                                    progress={"position": 20, "total": 20, "percent": 100}))
    for field in ("percent", "position", "total", "overall-verified", "overall-pending"):
        assert nodes[field]["textContent"] == "—"
    assert nodes["round-percent"]["textContent"] == "100.0%"
    assert nodes["progress-fill"]["style"]["width"] == "0%"
    assert "aria-valuenow" not in nodes["progress"]["attributes"]
    assert nodes["overall-status"]["textContent"].startswith("累计状态暂不可用")
    assert nodes["overall-status"]["dataset"]["tone"] == "warn"


def test_subset_completion_is_explicitly_limited_to_selected_stocks():
    nodes, = render_snapshots(snapshot(state="completed", processes={"collector": False}))
    assert nodes["state-label"]["textContent"] == "定向补采已结束"
    assert "仅处理所选股票" in nodes["state-desc"]["textContent"]
    assert "本轮完成不代表全市场完成" in nodes["round-scope"]["textContent"]
    assert nodes["overall-pending"]["textContent"] == "200"
    assert nodes["collector"]["textContent"] == "采集进程 · 未运行"


@pytest.mark.parametrize("daemon_status,daemon_label", [("backoff", "等待重启"), ("cooldown", "冷却中")])
def test_daemon_waiting_does_not_replace_stopped_task_state(daemon_status, daemon_label):
    nodes, = render_snapshots(snapshot(state="stopped", processes={"collector": False},
                                      daemon={"alive": True, "status": daemon_status, "restart_count": 1}))
    assert nodes["state-label"]["textContent"] == "已停止"
    assert nodes["daemon-label"]["textContent"] == "自动守护 · " + daemon_label


def test_old_snapshot_does_not_assume_global_scope():
    data = snapshot(selection="unknown")
    del data["overall"]
    nodes, = render_snapshots(data)
    assert nodes["round-heading"]["textContent"] == "本轮采集进度"
    assert "选股范围未记录" in nodes["round-scope"]["textContent"]
    assert nodes["percent"]["textContent"] == "—"
    assert nodes["round-percent"]["textContent"] == "10.0%"


def test_overall_error_remains_plain_text():
    error = '<img src=x onerror="alert(1)">'
    nodes, = render_snapshots(snapshot(overall={"available": False, "error": error}))
    assert nodes["overall-status"]["textContent"] == "累计状态暂不可用：" + error
    assert nodes["overall-status"]["children"] == []


def test_scope_retry_count_is_separate_from_historical_restart_count():
    nodes, = render_snapshots(snapshot(daemon={
        "alive": True, "mode": "daily", "status": "idle", "last_scope_status": "needs_review",
        "restart_count": 4, "scope_retry_count": 2, "policy": {"scope_retry_limit": 2},
    }))
    assert nodes["daemon-scope-retries"]["textContent"] == "2"
    assert nodes["daemon-scope-retry-limit"]["textContent"] == "2"
    assert nodes["daemon-restarts"]["textContent"] == "4"
    assert nodes["daemon-retry-meta"]["hidden"] is False
    assert "本期自动补采" in PAGE.read_text(encoding="utf-8")
    assert "历史累计重启" in PAGE.read_text(encoding="utf-8")


def test_missing_scope_retry_fields_clear_previous_counts_without_inventing_zero():
    initial = snapshot(daemon={"alive": True, "status": "watching", "scope_retry_count": 1,
                               "policy": {"scope_retry_limit": 2}})
    _, missing, zero = render_snapshots(initial,
        snapshot(daemon={"alive": True, "status": "watching"}),
        snapshot(daemon={"alive": True, "status": "watching", "scope_retry_count": 0,
                         "policy": {"scope_retry_limit": 0}}))
    assert missing["daemon-scope-retries"]["textContent"] == "—"
    assert missing["daemon-scope-retry-limit"]["textContent"] == "—"
    assert zero["daemon-scope-retries"]["textContent"] == "0"
    assert zero["daemon-scope-retry-limit"]["textContent"] == "0"


@pytest.mark.parametrize("reason,explanation", [
    ("scope_retry_limit_reached", "本期自动补采已达到上限"),
    ("retry_no_progress", "补采未减少待处理股票"),
    ("retry_scope_unavailable", "无法确定需要补采的股票范围"),
    ("scope_verification_unconfirmed", "无法确认全市场核验结果"),
    ("pending_data_review", "剩余数据需要核查"),
])
def test_idle_scope_has_readable_reason_without_overriding_collector_state(reason, explanation):
    nodes, = render_snapshots(snapshot(state="incomplete", processes={"collector": False}, daemon={
        "alive": True, "mode": "daily", "status": "idle", "last_scope_status": "needs_review",
        "last_reason": reason,
    }))
    assert nodes["daemon-reason"]["hidden"] is False
    assert explanation in nodes["daemon-reason"]["textContent"]
    assert nodes["state-label"]["textContent"] == "本轮已结束 · 待核验"
    assert "等待下一次增量" in nodes["daemon-label"]["textContent"]


def test_unrecognized_reason_clears_previous_stop_explanation():
    _, nodes = render_snapshots(
        snapshot(daemon={"alive": True, "status": "idle", "last_reason": "retry_no_progress"}),
        snapshot(daemon={"alive": True, "status": "watching", "last_reason": "collector_alive"}),
    )
    assert nodes["daemon-reason"]["hidden"] is True
    assert "停止" not in nodes["daemon-reason"]["textContent"]


def test_event_age_includes_reader_time_and_does_not_reset_on_cached_response():
    observed_ms = 1790899200000  # 2026-10-02 00:00:00 UTC
    data = snapshot(observed_at="2026-10-02T00:00:00Z", age_seconds=10)
    first, cached = render_snapshots(
        {**data, "snapshot_age_seconds": 0},
        {**data, "snapshot_age_seconds": 2},
        clocks=[{"received_at": observed_ms + 2000, "now": observed_ms + 3000},
                {"received_at": observed_ms + 4000, "now": observed_ms + 5000}],
    )
    assert first["event-age"]["textContent"] == "13 秒"
    assert cached["event-age"]["textContent"] == "15 秒"


@pytest.mark.parametrize("observed_at", [None, "invalid timestamp"])
def test_event_age_falls_back_to_receipt_time_and_known_cache_age(observed_at):
    nodes, = render_snapshots(
        snapshot(observed_at=observed_at, age_seconds=10, snapshot_age_seconds=2),
        clocks=[{"received_at": 100000, "now": 103000}],
    )
    assert nodes["event-age"]["textContent"] == "15 秒"


def test_unknown_event_age_does_not_invent_an_event_timestamp():
    nodes, = render_snapshots(snapshot(age_seconds=None),
                             clocks=[{"received_at": 100000, "now": 103000}])
    assert nodes["event-age"]["textContent"] == "暂无事件"
