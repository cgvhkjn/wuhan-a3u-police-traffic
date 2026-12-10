"""跨模块集成：用真实契约实现替换队长测试用的 Fake，验证大厅闭环能跑通。

本文件的重点不是重复单测，而是证明三件事：
1. `SQLiteAuditLogStore` 满足 `REQUIRED_PORTS['audit_port']`，装配进 `MissionOrchestrator` 后
   大厅问答与叫号的留痕真的落盘；
2. 审核知识库的转人工结论能被编排器识别并触发兜底话术；
3. 看板后端在装配编排器后可以驱动问答、叫号与急停，且急停后锁定。
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("fastapi", reason="看板后端测试需要 fastapi")
pytest.importorskip("httpx", reason="FastAPI TestClient 依赖 httpx")

from fastapi.testclient import TestClient

from contracts.models import HallQueryRequest, QueueSource, SceneMode
from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore
from hall_service import DualSourceQueueService, load_default_knowledge_base
from orchestrator import (
    MissionOrchestrator,
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeMotionPort,
    FakeNavPort,
    FakePerceptionPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
    FakeTimingAdvisorPort,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture()
def runtime(tmp_path: Path):
    store = SQLiteAuditLogStore(tmp_path / "audit.db")
    safety = FakeSafetyPort()
    kb = load_default_knowledge_base()
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    queue = DualSourceQueueService(allowed_windows=[w.window_id for w in cfg.windows])
    orch = MissionOrchestrator(
        config=cfg,
        approved_actions=load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml"),
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=safety,
        signal_port=FakeSignalSourcePort(),
        audit_port=store,
        hall_kb_port=kb,
        queue_port=queue,
        perception_port=FakePerceptionPort(),
        timing_advisor_port=FakeTimingAdvisorPort(),
        offline_timing_plans=load_offline_timing_plans(
            REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
        ),
    )
    yield orch, store, queue, safety
    store.close()


def test_hall_query_is_persisted_with_real_audit_store(runtime) -> None:
    orch, store, _queue, _safety = runtime
    res = orch.handle_hall_query(
        HallQueryRequest(query_text="驾驶证到期了怎么换证", timestamp_ms=11_000)
    )
    assert res.needs_human_review is False
    assert "身份证明" in res.answer_text or "体检" in res.answer_text

    rows = store.query_recent(limit=5)
    assert rows[0]["category"] == "hall_query"
    assert rows[0]["result"] == "ANSWERED"
    assert rows[0]["metadata"]["docs"] == ["DL-RENEW-EXPIRY"]
    assert store.pending_count() == 1


def test_out_of_scope_query_forces_human_fallback(runtime) -> None:
    orch, store, _queue, _safety = runtime
    res = orch.handle_hall_query(
        HallQueryRequest(query_text="能不能帮我把违章罚款免了", timestamp_ms=12_000)
    )
    assert res.needs_human_review is True
    assert "人工" in res.answer_text or "工作人员" in res.answer_text

    latest = store.query_recent(limit=1)[0]
    assert latest["result"] == "FALLBACK_HUMAN"
    assert latest["human_review_required"] is True


def test_manual_queue_call_flows_through_orchestrator(runtime) -> None:
    orch, store, queue, _safety = runtime
    record = queue.submit_manual_call("A012", "W01", "staff_01", 20_000)
    called = orch.handle_queue_call(now_ms=20_100, manual_call=record)
    assert called is not None and called.source is QueueSource.MANUAL

    latest = store.query_recent(limit=1, category="queue_call")[0]
    assert "staff_01" in latest["human_annotation"]
    assert latest["metadata"]["source"] == "manual"


def test_dashboard_drives_orchestrator_and_locks_on_estop(runtime) -> None:
    orch, store, queue, safety = runtime
    app = create_app(
        orchestrator=orch,
        audit_store=store,
        knowledge_base=load_default_knowledge_base(),
        queue_service=queue,
    )
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        answered = client.post("/api/hall/query", json={"query_text": "新车怎么上牌"})
        assert answered.status_code == 200
        assert answered.json()["needs_human_review"] is False

        client.post("/api/queue/manual", json={"ticket_no": "B020", "window_id": "W02", "operator_id": "staff_09"})
        called = client.post("/api/queue/next")
        assert called.json()["called"] is True
        assert called.json()["ticket_no"] == "B020"

        snapshot = client.get("/api/snapshot").json()
        assert snapshot["scene"] == SceneMode.HALL_SERVICE.value
        assert snapshot["pending_audit_logs"] >= 2

        stop = client.post("/api/estop", json={"operator_id": "staff_09", "reason": "集成测试急停"})
        assert stop.status_code == 200
        assert stop.json()["scene"] == SceneMode.ESTOP.value
        assert stop.json()["control_owner"] == "HUMAN"

        blocked = client.post("/api/hall/query", json={"query_text": "驾驶证到期了怎么换证"})
        assert blocked.status_code == 409, "急停锁定期间自动任务必须被拒绝"

        # 底层软件急停未解除时不得恢复自动作业
        blocked_recovery = client.post(
            "/api/recovery", json={"operator_id": "staff_09", "note": "急停仍在"}
        )
        assert blocked_recovery.json()["recovered"] is False

        safety.emergency.software_emergency_stop = False
        safety.emergency.reason = "Reason_UNDEFINED"
        recovered = client.post(
            "/api/recovery", json={"operator_id": "staff_09", "note": "现场已确认"}
        )
        assert recovered.json()["recovered"] is True
        assert recovered.json()["scene"] == SceneMode.IDLE.value


def test_dashboard_monitor_uses_orchestrator_and_local_frame(runtime, tmp_path) -> None:
    orch, store, _queue, _safety = runtime
    frame = tmp_path / "authorized.jpg"
    frame.write_bytes(b"test-frame")
    plans = tuple(load_offline_timing_plans(
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
    ))
    app = create_app(
        orchestrator=orch, audit_store=store, frame_path=frame, timing_plans=plans
    )
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        result = client.post("/api/monitor/timing", json={
            "intersection_id": "sim-junction", "period_label": "09:30-16:30"
        })
        assert result.status_code == 200
        plan = result.json()
        assert plan["recommendation"]["simulation_only"]
        selected = next(p for p in plans if p.plan_id == plan["recommendation"]["recommended_plan_id"])
        assert sum(phase["seconds"] for phase in plan["phases"]) == selected.cycle_sec
        assert client.get("/api/monitor/frame").content == b"test-frame"

        with client.websocket_connect("ws://localhost/ws/live") as live:
            snapshot = live.receive_json()
        assert snapshot["frame_configured"]
        assert snapshot["timing"] == plan
        assert snapshot["review_items"][0]["category"] == "traffic_timing_recommendation"


def test_demo_runs_offline_and_uses_isolated_simulation(tmp_path, monkeypatch) -> None:
    from dashboard.app import build_default_app

    monkeypatch.setenv("HALL_DASHBOARD_DEMO", "1")
    monkeypatch.setenv("AUDIT_DB", str(tmp_path / "demo.db"))
    app = build_default_app()
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        snapshot = client.get("/api/snapshot").json()
        assert snapshot["orchestrator_bound"] and snapshot["synthetic_frame"]
        assert "模拟" in snapshot["mode_label"]
        response = client.post("/api/hall/query", json={"query_text": "驾驶证到期了怎么换证"})
        assert response.status_code == 200 and not response.json()["needs_human_review"]
        timing = client.post(
            "/api/monitor/timing",
            json={"intersection_id": "sim", "period_label": "09:30-16:30"},
        ).json()
        assert timing["recommendation"]["simulation_only"] and len(timing["phases"]) == 3
        review = client.get("/api/snapshot").json()["review_items"][0]
        ack = client.post(
            f"/api/audit/review/{review['event_id']}/ack", json={"operator_id": "staff_01"},
        )
        assert ack.json() == {"status": "acknowledged"}
        assert client.get("/api/snapshot").json()["review_items"] == []
        assert client.post("/api/estop", json={}).json()["software_estop_accepted"] is True
        assert client.post("/api/queue/next").status_code == 409
        assert client.post("/api/recovery", json={}).json()["recovered"] is True
    app.state.audit_store.close()
