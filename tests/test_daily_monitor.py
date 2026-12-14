"""Render daily daemon snapshots with a tiny local DOM; no HTTP or market calls."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess

import pytest


NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="Node.js required for dashboard JavaScript")
PAGE = Path(__file__).resolve().parents[1] / "src" / "stock_ingest" / "monitor.html"


def render_daily(*, alive=True, last_scope_status="completed", collector=False):
    script = re.search(r"<script>(.*?)</script>", PAGE.read_text(encoding="utf-8"), re.S).group(1)
    payload = {
        "state": "running" if collector else "incomplete" if last_scope_status == "needs_review" else "completed",
        "processes": {"collector": collector, "supervisor": collector},
        "progress": {"percent": 100, "position": 10, "total": 10},
        "daemon": {
            "mode": "daily", "status": "idle", "alive": alive, "restart_count": 3,
            "last_scope_status": last_scope_status, "finished_end_date": "2026-10-01",
            "next_collection_at": "2026-10-02T12:00:00Z",
        },
        "notices": [], "recent": [],
    }
    harness = r'''
const testNodes = new Map();
function testElement() {
  return {textContent:"", hidden:false, dataset:{}, style:{}, children:[],
    addEventListener(){}, setAttribute(){}, removeAttribute(){},
    replaceChildren(){this.children=[];}, append(item){this.children.push(item);},
    get childElementCount(){return this.children.length;}};
}
global.document = {getElementById(id){if(!testNodes.has(id)) testNodes.set(id,testElement()); return testNodes.get(id);},
  createElement:testElement, addEventListener(){}};
global.window = {addEventListener(){}};
global.setTimeout = () => 0;
global.setInterval = () => 0;
global.clearTimeout = () => {};
global.fetch = () => new Promise(() => {});
'''
    harness += script + "\nrender(" + json.dumps(payload) + ");\n"
    harness += "console.log(JSON.stringify(Object.fromEntries(testNodes)));"
    result = subprocess.run([NODE, "-e", harness], text=True, encoding="utf-8", capture_output=True,
                            timeout=15, env={**os.environ, "TZ": "America/Los_Angeles"})
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.mark.parametrize("scope,label,tone", [
    ("completed", "等待下次增量采集", "good"),
    ("needs_review", "本轮有待复核数据，等待下一次增量", "warn"),
])
def test_daily_idle_has_correct_label_and_shanghai_schedule(scope, label, tone):
    nodes = render_daily(last_scope_status=scope)
    assert nodes["state-label"]["textContent"] == ("本轮已结束 · 待核验" if scope == "needs_review" else "本轮已完成")
    assert nodes["daemon-label"]["textContent"] == "自动守护 · " + label
    assert nodes["daemon-label"]["dataset"]["tone"] == tone
    assert nodes["daemon-schedule"]["hidden"] is False
    assert nodes["daemon-next-collection"]["textContent"].endswith("20:00:00")
    assert nodes["daemon-finished"]["textContent"] == "2026-10-01"
    assert nodes["daemon-next-wrap"]["hidden"] is True
    assert nodes["collector"]["textContent"] == "采集进程 · 未运行"


@pytest.mark.parametrize("alive,label", [(False, "未运行"), (None, "待确认")])
def test_saved_idle_cannot_claim_automatic_collection_without_live_daemon(alive, label):
    nodes = render_daily(alive=alive)
    assert nodes["daemon-label"]["textContent"] == "自动守护 · " + label
    assert nodes["daemon-schedule"]["hidden"] is True
    assert nodes["state-label"]["textContent"] == "本轮已完成"


def test_saved_idle_does_not_hide_a_live_collector():
    nodes = render_daily(collector=True)
    assert nodes["state-label"]["textContent"] == "运行中"
    assert nodes["collector"]["textContent"] == "采集进程 · 运行中"
