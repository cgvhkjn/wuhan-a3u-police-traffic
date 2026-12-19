"""双站 80 笔模拟叫号，对照已登记的窗口表，不访问实体设备。"""

import pytest
import yaml

from contracts import QueueCallRecord, QueueSource
from orchestrator import load_site_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.scenarios.test_offline_admission import SiteRPC, _assemble, start_hardware  # noqa: F401


@pytest.mark.parametrize("site,floor,count", [(SITE_1F_RAMP, 1, 2), (SITE_8F_HALL, 8, 3)])
@pytest.mark.parametrize("source", [QueueSource.API, QueueSource.MANUAL])
def test_offline_window_delivery(site, floor, count, source, start_hardware):  # noqa: F811
    raw = yaml.safe_load(site.read_text(encoding="utf-8"))
    windows = raw["hall_service"]["windows"]
    assert [w["window_id"] for w in windows] == [f"W{i:02d}" for i in range(1, count + 1)]
    cfg = load_site_config(site).model_copy(update={"mode": "hardware"})
    rpc = SiteRPC(cfg)
    orch, audit, queue = _assemble(cfg, rpc)
    start_hardware(orch)
    seen = set()
    traces = set()
    for n in range(1, 21):
        w = windows[(n - 1) % count]
        ticket = ("A" if source == QueueSource.API else "M") + f"{floor}{n:02d}"
        now = 1000 * n
        if source == QueueSource.API:
            queue.queue.append(
                QueueCallRecord(
                    ticket_no=ticket,
                    window_id=w["window_id"],
                    source=source,
                    timestamp_ms=now,
                )
            )
        else:
            queue.submit_manual_call(ticket, w["window_id"], "qa_operator", now)
        offset = len(rpc.calls)
        record = orch.handle_queue_call(now + 100)
        assert record and (record.ticket_no, record.source) == (ticket, source)
        calls = rpc.calls[offset:]
        (q,) = [p for route, p in calls if route == "queue"]
        assert (q["site_id"], q["ticket"], q["window"], q["label"], q["hint"]) == (
            raw["site"]["site_id"],
            ticket,
            w["window_id"],
            w["label"],
            w["direction_hint"],
        )
        rid = q["request_id"]
        assert rid and rid not in seen
        seen.add(rid)
        name = f"queue/call_{rid}.wav"
        ready = [p for route, p in calls if route == "ready" and p["name"] == name]
        assert ready and all(p["request_id"] == rid and p["purpose"] == "queue" for p in ready)
        assert len(rpc.media) == n and rpc.media[-1]["file_name"] == name
        entry = audit.order[-1]
        assert entry.category == "queue_call" and entry.result == "CALLED"
        assert entry.trace_id == rpc.media[-1]["trace_id"] != ""
        assert entry.trace_id not in traces
        traces.add(entry.trace_id)
        assert entry.site_id == raw["site"]["site_id"] and entry.metadata["source"] == source.value
        assert (
            "qa_operator" if source == QueueSource.MANUAL else "授权测试叫号"
        ) in entry.human_annotation
        assert entry.event_id
    assert not rpc.unexpected and not rpc.motion and not queue.queue
    assert len([e for e in audit.order if e.category == "queue_call"]) == 20
