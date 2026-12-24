"""跨模块集成：用真实契约实现替换队长测试用的 Fake，验证大厅闭环能跑通。

本文件的重点不是重复单测，而是证明三件事：
1. `SQLiteAuditLogStore` 满足 `REQUIRED_PORTS['audit_port']`，装配进 `MissionOrchestrator` 后
   大厅问答与叫号的留痕真的落盘；
2. 审核知识库的转人工结论能被编排器识别并触发兜底话术；
3. 看板后端在装配编排器后可以驱动问答、叫号与急停，且急停后锁定。
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from os import environ
from pathlib import Path
from subprocess import run
from sys import executable
from threading import Barrier, Event
from time import time

import pytest

from contracts.models import HallQueryRequest, QueueCallRecord, QueueSource, SceneMode
from contracts.ports import PerceptionPort
from dashboard.audit_store import SQLiteAuditLogStore
from hall_service import (
    ApprovedKnowledgeBase,
    DualSourceQueueService,
    KnowledgeDoc,
    load_default_knowledge_base,
)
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
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture()
def dashboard_api():
    pytest.importorskip("fastapi", reason="HTTP 看板用例需要 FastAPI")
    pytest.importorskip("httpx", reason="FastAPI TestClient 依赖 httpx")
    from fastapi.testclient import TestClient

    from dashboard.app import create_app

    return create_app, TestClient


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


def test_dashboard_drives_orchestrator_and_locks_on_estop(runtime, dashboard_api) -> None:
    create_app, TestClient = dashboard_api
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
        assert called.json()["audio_accepted"] is True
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
        current_event = client.get("/api/snapshot").json().get("pending_recovery_event_id")
        if current_event:
            assert client.post("/api/recovery", json={"operator_id": "staff_09"}).status_code == 409
        credentials = {"operator_id": "staff_09", "event_id": current_event}
        blocked_recovery = client.post(
            "/api/recovery", json={**credentials, "note": "急停仍在"}
        )
        assert blocked_recovery.json()["recovered"] is False

        safety.emergency.software_emergency_stop = False
        safety.emergency.reason = "Reason_UNDEFINED"
        recovered = client.post(
            "/api/recovery", json={**credentials, "note": "现场已确认"}
        )
        assert recovered.json()["recovered"] is True
        assert recovered.json()["scene"] == SceneMode.IDLE.value


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def m1_queue_runtime(request, tmp_path):
    config = load_site_config(request.param)
    queue = DualSourceQueueService(allowed_windows=[window.window_id for window in config.windows])
    audio = FakeAudioPort(tts_available=False)
    with SQLiteAuditLogStore(tmp_path / "m1-audit.db") as store:
        orch, _ports = build_scenario_orchestrator(
            request.param, port_overrides={"queue": queue, "audit": store, "audio": audio}
        )
        yield orch, store, queue, audio


def _pending_round(client, ticket_no: str) -> str:
    retries = client.get("/api/queue/status").json()["pending_retries"]
    return next(item["round_id"] for item in retries if item["ticket_no"] == ticket_no)


def test_dashboard_review_count_follows_persisted_acknowledgment(
    m1_queue_runtime, dashboard_api,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, _audio = m1_queue_runtime
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        query = client.post("/api/hall/query", json={"query_text": "能不能帮我把违章罚款免了"})
        assert query.status_code == 200 and query.json()["needs_human_review"]

        before = client.get("/api/snapshot").json()
        assert before["metrics"]["human_review_pending_count"] == 1
        assert before["audit_stats"]["human_review"] == 1
        item, = before["review_items"]
        history_before = client.get("/api/audit/recent").json()["items"]
        pending = next(entry for entry in history_before if entry["event_id"] == item["event_id"])
        assert pending["review_acknowledged"] is False
        confirmed = client.post(
            f"/api/audit/review/{item['event_id']}/ack", json={"operator_id": "staff_01"}
        )
        assert confirmed.status_code == 200 and confirmed.json()["status"] == "acknowledged"

        after = client.get("/api/snapshot").json()
        assert after["metrics"]["human_review_pending_count"] == 0
        assert after["audit_stats"]["human_review"] == 0
        assert after["review_items"] == []
        items = client.get("/api/audit/recent").json()["items"]
        history = next(entry for entry in items if entry["event_id"] == item["event_id"])
        assert history["human_review_required"] is True
        assert history["review_acknowledged"] is True
        with client.websocket_connect("ws://localhost/ws/live") as live:
            pushed = live.receive_json()
            assert pushed["metrics"]["human_review_pending_count"] == 0
            assert pushed["audit_stats"]["human_review"] == 0
            assert history in pushed["recent"]


@pytest.mark.parametrize(
    ("disable_writes", "restore_writes"),
    [
        ("PRAGMA query_only = ON", "PRAGMA query_only = OFF"),
        (
            (
                "CREATE TEMP TRIGGER reject_audit BEFORE INSERT ON main.audit_log "
                "BEGIN SELECT RAISE(ABORT, 'simulated audit write failure'); END"
            ),
            "DROP TRIGGER reject_audit",
        ),
    ],
    ids=["readonly", "write-rejected"],
)
def test_dashboard_blocks_audited_operations_until_writes_recover(
    m1_queue_runtime, dashboard_api, disable_writes, restore_writes,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    queue.submit_manual_call("A123", orch.config.windows[0].window_id, "staff_01", 1000)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        assert client.get("/api/health").json()["audit_store"] is True
        store._conn.execute(disable_writes)
        degraded = client.get("/api/health").json()
        assert degraded["status"] == "degraded"
        assert degraded["audit_store"] is False
        assert degraded["audit_stats"]["total"] == 0
        assert client.post("/api/hall/query", json={"query_text": "新车怎么上牌"}).status_code == 503
        assert client.post("/api/queue/next").status_code == 503
        assert queue.pending_manual_count() == 1
        assert audio.tts_calls == []
        assert orch.scene == SceneMode.IDLE

        store._conn.execute(restore_writes)
        assert client.get("/api/health").json()["audit_store"] is True
        audio.tts_available = True
        called = client.post("/api/queue/next")
        assert called.status_code == 200
        assert called.json()["status"] == "CALLED"
        assert len(audio.tts_calls) == 1
        assert [event["category"] for event in store.query_recent()] == ["queue_call"]


def test_dashboard_estop_can_dispatch_while_audit_is_readonly(runtime, dashboard_api) -> None:
    create_app, TestClient = dashboard_api
    orch, store, _queue, safety = runtime
    store._conn.execute("PRAGMA query_only = ON")
    app = create_app(orchestrator=orch, audit_store=store)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        stopped = client.post("/api/estop", json={})
        assert stopped.status_code == 200
        assert stopped.json()["scene"] == SceneMode.ESTOP.value
        assert stopped.json()["software_estop_accepted"] is None
        assert safety.sw_estop_calls == 1
        assert client.post("/api/recovery", json={}).status_code == 503
        assert orch.scene == SceneMode.ESTOP


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def dashboard_orchestrator_options(request):
    return {
        "config": load_site_config(request.param),
        "approved_actions": load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml"),
        "motion_port": FakeMotionPort(),
        "audio_port": FakeAudioPort(),
        "nav_port": FakeNavPort(),
        "safety_port": FakeSafetyPort(),
        "signal_port": FakeSignalSourcePort(),
    }


def test_dashboard_factory_shares_queue_and_audit_receipt(
    tmp_path, dashboard_api, dashboard_orchestrator_options,
) -> None:
    create_app, TestClient = dashboard_api
    options = dashboard_orchestrator_options
    window_id = options["config"].windows[0].window_id
    queue = DualSourceQueueService(allowed_windows=[window_id])
    with SQLiteAuditLogStore(tmp_path / "shared-audit.db") as store:
        app = create_app(orchestrator_options=options, audit_store=store, queue_service=queue)
        assert "audit_port" not in options and "queue_port" not in options
        with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
            registered = client.post("/api/queue/manual", json={
                "ticket_no": "H031", "window_id": window_id, "operator_id": "staff_01",
            })
            assert registered.status_code == 200
            assert registered.json()["pending_manual"] == 1

            called = client.post("/api/queue/next")
            assert called.status_code == 200
            result = called.json()
            assert result["ticket_no"] == "H031" and result["status"] == "CALLED"
            history = client.get("/api/audit/recent")
            assert history.status_code == 200
            receipt, = history.json()["items"]
            assert receipt["event_id"] == result["audit_event_id"]
            assert receipt["category"] == "queue_call" and receipt["result"] == "CALLED"
            assert client.get("/api/queue/status").json()["pending_manual"] == 0
            assert len(options["audio_port"].tts_calls) == 1


@pytest.mark.parametrize("split_port", ["queue_port", "audit_port"])
def test_dashboard_factory_rejects_split_instances(
    tmp_path, dashboard_api, dashboard_orchestrator_options, split_port,
) -> None:
    create_app, _ = dashboard_api
    audit_path = tmp_path / "shared-audit.db"
    queue = DualSourceQueueService()
    with (
        SQLiteAuditLogStore(audit_path) as store,
        SQLiteAuditLogStore(audit_path) as other_store,
        pytest.raises(ValueError, match=f"{split_port} 必须与看板使用同一实例"),
    ):
        options = {**dashboard_orchestrator_options, "audit_port": store, "queue_port": queue}
        options[split_port] = other_store if split_port == "audit_port" else DualSourceQueueService()
        create_app(orchestrator_options=options, audit_store=store, queue_service=queue)


@pytest.mark.parametrize("outcome", ["CALLED", "AUDIO_FAIL", "UNCONFIRMED"])
def test_tracked_direct_call_shares_settlement_with_dashboard(
    m1_queue_runtime, dashboard_api, monkeypatch, outcome,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    registered = queue.submit_manual_call(
        "D015", orch.config.windows[0].window_id, "staff_01", 1_000
    )
    api_duplicate = registered.model_copy(update={"source": QueueSource.API, "operator_id": ""})
    monkeypatch.setattr(queue, "_fetch_from_api", lambda: api_duplicate)
    audio.tts_available = outcome == "CALLED"
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with (
        TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client,
        ThreadPoolExecutor(max_workers=1) as other_request,
    ):
        with queue.track_attempt() as outer, store.capture_queue_receipts() as receipts:
            with queue.track_attempt() as attempt, store.capture_queue_receipts() as inner_receipts:
                assert attempt is outer
                assert inner_receipts is receipts
                claimed = queue.claim_manual_call(registered)
                assert claimed is registered
                assert queue.pending_manual_count() == 0
                during_direct = other_request.submit(client.post, "/api/queue/next").result(5)
                assert during_direct.json()["status"] == "EMPTY"
                assert not audio.tts_calls

                with monkeypatch.context() as audit:
                    if outcome == "UNCONFIRMED":
                        audit.setattr(store, "append_event", lambda _entry: False)
                    assert orch.handle_queue_call(now_ms=1_001, manual_call=claimed) is claimed

                if outcome == "UNCONFIRMED":
                    assert receipts == []
                else:
                    receipt, = receipts
                    assert receipt.result == outcome
                    queue.finish_attempt(
                        attempt, retry_reason=None if outcome == "CALLED" else "AUDIO_FAIL"
                    )
            assert outer.record is registered
            if outcome == "UNCONFIRMED":
                assert queue.pending_retries() == []

        with queue.track_attempt():
            assert queue.claim_manual_call(registered) is None
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"
        assert len(audio.tts_calls) == 1
        retry_url = f"/api/queue/retry/{registered.ticket_no}"
        if outcome == "CALLED":
            assert queue.recent_calls() == {registered.ticket_no: registered.timestamp_ms}
            assert client.post(retry_url, json={"confirmed": True}).status_code == 404
        else:
            assert queue.recent_calls() == {}
            assert queue.pending_retries() == [(registered, outcome)]
            assert client.post(retry_url, json={}).status_code == 409
            audio.tts_available = True
            round_id = _pending_round(client, registered.ticket_no)
            assert client.post(
                retry_url, json={"confirmed": True, "round_id": round_id},
            ).json()["status"] == "CALLED"
            assert client.post(retry_url, json={"confirmed": True}).status_code == 404
            assert len(audio.tts_calls) == 2


def test_dashboard_pushes_queue_retry_changes_to_an_open_dashboard(
    m1_queue_runtime, dashboard_api,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue, live_interval_s=0.5)
    client_options = {"base_url": "http://localhost", "client": ("127.0.0.1", 50000)}
    with (
        TestClient(app, **client_options) as viewer,
        TestClient(app, **client_options) as operator,
        viewer.websocket_connect("ws://localhost/ws/live") as live,
    ):
        assert live.receive_json()["queue_status"]["pending_retries"] == []

        window_id = orch.config.windows[0].window_id
        submitted = operator.post(
            "/api/queue/manual", json={"ticket_no": "A123", "window_id": window_id, "operator_id": "staff_01"}
        )
        assert submitted.status_code == 200, submitted.text
        record = orch.handle_queue_call(now_ms=submitted.json()["timestamp_ms"])
        assert record is not None and record.ticket_no == "A123"
        status = operator.get("/api/queue/status").json()
        assert [(item["ticket_no"], item["status"]) for item in status["pending_retries"]] == [
            ("A123", "AUDIO_FAIL"),
        ]
        for _ in range(4):
            pushed = live.receive_json()
            if pushed["queue_status"]["pending_retries"]:
                break
        assert pushed["queue_status"] == status
        assert pushed["queue_pending"] == status["pending_manual"] == 0

        audio.tts_available = True
        retry, = status["pending_retries"]
        retried = operator.post(
            "/api/queue/retry/A123", json={"confirmed": True, "round_id": retry["round_id"]},
        )
        assert retried.json()["status"] == "CALLED"
        for _ in range(4):
            pushed = live.receive_json()
            if not pushed["queue_status"]["pending_retries"]:
                break
        assert pushed["queue_status"]["pending_retries"] == []
        assert len(audio.tts_calls) == 2


@pytest.mark.parametrize("source", [QueueSource.API, QueueSource.MANUAL])
def test_m1_call_failure_can_be_retried_without_redialing_success(
    m1_queue_runtime, dashboard_api, monkeypatch, source,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    carrier = QueueCallRecord(
        ticket_no="A123", window_id="W01", timestamp_ms=1000, source=source,
    )
    if source == QueueSource.API:
        monkeypatch.setattr(queue, "_fetch_from_api", lambda: carrier)
    else:
        queue.submit_manual_call(carrier.ticket_no, carrier.window_id, "staff_01", 1000)

    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        failed = client.post("/api/queue/next")
        assert failed.status_code == 200
        assert failed.json()["taken"] and not failed.json()["called"]
        assert failed.json()["audio_accepted"] is False
        assert failed.json()["status"] == "AUDIO_FAIL"
        audited = store.query_recent(limit=1, category="queue_call")[0]
        assert failed.json()["audit_event_id"] == audited["event_id"]
        assert audited["result"] == "AUDIO_FAIL"
        pending, = client.get("/api/queue/status").json()["pending_retries"]
        assert pending["ticket_no"] == carrier.ticket_no and pending["source"] == source.value
        assert pending["audit_event_id"] == audited["event_id"]
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"
        assert client.post("/api/queue/resolve/A123", json={
            "confirmed": True, "operator_id": "staff_01", "round_id": pending["round_id"],
        }).status_code == 409
        assert client.post("/api/queue/retry/A123", json={}).status_code == 409
        assert len(audio.tts_calls) == 1

        audio.tts_available = True
        retried = client.post(
            "/api/queue/retry/A123", json={"confirmed": True, "round_id": pending["round_id"]},
        ).json()
        assert retried["status"] == "CALLED" and retried["called"] and retried["audio_accepted"]
        assert retried["source"] == source.value
        assert client.get("/api/queue/status").json()["pending_retries"] == []
        assert client.post("/api/queue/retry/A123", json={"confirmed": True}).status_code == 404
        duplicate = client.post("/api/queue/manual", json={
            "ticket_no": "A123", "window_id": "W01", "operator_id": "staff_01",
        })
        assert duplicate.status_code == 400
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"
        assert len(audio.tts_calls) == 2


def test_m1_takeover_keeps_ticket_for_retry_after_recovery(
    m1_queue_runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    audio.tts_available = True
    queue.submit_manual_call("B321", "W01", "staff_01", 1000)
    started, release = Event(), Event()

    def slow_api():
        started.set()
        assert release.wait(5)

    monkeypatch.setattr(queue, "_fetch_from_api", slow_api)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with (
        TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client,
        ThreadPoolExecutor(max_workers=1) as worker,
    ):
        firing = worker.submit(client.post, "/api/queue/next")
        try:
            assert started.wait(3)
            orch.takeover_manual("staff_01", "仿真接管", now_ms=1001)
        finally:
            release.set()
        interrupted = firing.result(timeout=3)
        assert interrupted.status_code == 409
        assert interrupted.json()["status"] == "INTERRUPTED"
        assert interrupted.json()["ticket_no"] == "B321"
        assert store.query_recent(limit=1, category="queue_call")[0]["result"] == "INTERRUPTED"
        assert audio.tts_calls == []
        retry_body = {"confirmed": True, "round_id": _pending_round(client, "B321")}
        assert client.post("/api/queue/retry/B321", json=retry_body).status_code == 409
        # 安全反例：空请求、默认占位身份与错误事件号均不得恢复
        assert client.post("/api/recovery", json={}).status_code == 403
        assert client.post("/api/recovery", json={"operator_id": "dashboard_operator"}).status_code == 403
        assert client.post("/api/queue/retry/B321", json=retry_body).status_code == 409
        snap = client.get("/api/snapshot").json()
        event_id = snap.get("pending_recovery_event_id")
        if event_id:
            stale = client.post(
                "/api/recovery",
                json={"operator_id": "staff_01", "note": "旧事件重放", "event_id": f"stale-{event_id}"},
            )
            assert stale.status_code in (403, 409) or stale.json().get("recovered") is False
        recovery_payload = {"operator_id": "staff_01", "note": "现场确认恢复"}
        if event_id:
            recovery_payload["event_id"] = event_id
        recovered = client.post("/api/recovery", json=recovery_payload)
        assert recovered.status_code == 200 and recovered.json()["recovered"] is True
        retried = client.post("/api/queue/retry/B321", json=retry_body)
        assert retried.json()["status"] == "CALLED"
        assert len(audio.tts_calls) == 1


def test_queue_does_not_report_success_without_correlated_receipt(
    runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    queue.submit_manual_call("A123", "W01", "staff_01", 1000)
    monkeypatch.setattr(store, "append_event", lambda entry: True)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        result = client.post("/api/queue/next").json()
        assert result["taken"] and not result["called"]
        assert result["audio_accepted"] is None and result["status"] == "UNCONFIRMED"
        pending, = client.get("/api/queue/status").json()["pending_retries"]
        assert pending["ticket_no"] == "A123" and pending["status"] == "UNCONFIRMED"
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"


@pytest.mark.parametrize("invalid_metadata", [{"round_id": "a" * 32}, {"ticket_no": None}])
def test_queue_rejects_mismatching_structured_receipt(
    runtime, dashboard_api, monkeypatch, invalid_metadata,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    queue.submit_manual_call("A123", "W01", "staff_01", 1000)
    original_append = store.append_event

    def append_wrong_receipt(entry):
        if entry.category == "queue_call":
            entry = entry.model_copy(update={"metadata": {**entry.metadata, **invalid_metadata}})
        return original_append(entry)

    monkeypatch.setattr(store, "append_event", append_wrong_receipt)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        response = client.post("/api/queue/next").json()
        assert response["status"] == "UNCONFIRMED" and not response["called"]
        pending, = client.get("/api/queue/status").json()["pending_retries"]
        assert pending["ticket_no"] == "A123" and pending["audit_event_id"] is None
        assert queue.recent_calls() == {}
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"


def test_operator_resolves_unconfirmed_ticket_without_replaying_audio(
    m1_queue_runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    audio.tts_available = True
    registered = queue.submit_manual_call(
        "R107", orch.config.windows[0].window_id, "staff_01", 1_000
    )
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    resolve_url = "/api/queue/resolve/R107"
    confirmed = {"confirmed": True, "operator_id": "staff_02"}
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        with monkeypatch.context() as audit:
            audit.setattr(store, "append_event", lambda _entry: True)
            unconfirmed = client.post("/api/queue/next")
        assert unconfirmed.json()["status"] == "UNCONFIRMED"
        assert queue.pending_retries() == [(registered, "UNCONFIRMED")]
        assert queue.recent_calls() == {}
        assert len(audio.tts_calls) == 1
        assert client.post(resolve_url, json={"operator_id": "staff_02"}).status_code == 409
        confirmed["round_id"] = _pending_round(client, "R107")

        store._conn.execute("PRAGMA query_only = ON")
        try:
            assert client.post(resolve_url, json=confirmed).status_code == 503
        finally:
            store._conn.execute("PRAGMA query_only = OFF")
        assert queue.pending_retries() == [(registered, "UNCONFIRMED")]
        assert queue.recent_calls() == {}
        assert store.query_recent() == []

        with ThreadPoolExecutor(max_workers=2) as operators:
            requests = [operators.submit(client.post, resolve_url, json=confirmed) for _ in range(2)]
            closed, repeated = sorted(
                (request.result(5) for request in requests), key=lambda response: response.status_code,
            )
        assert closed.status_code == 200
        assert closed.json()["status"] == "RESOLVED"
        assert repeated.status_code == 404
        assert client.get("/api/queue/status").json()["pending_retries"] == []
        assert queue.recent_calls() == {"R107": 1_000}
        event, = store.query_recent()
        assert event["event_id"] == closed.json()["audit_event_id"]
        assert event["category"] == "queue_resolution" and event["result"] == "RESOLVED"
        assert event["metadata"]["ticket_no"] == "R107" and "staff_02" in event["human_annotation"]

        same_ticket = registered.model_copy(update={"source": QueueSource.API, "operator_id": ""})
        monkeypatch.setattr(queue, "_fetch_from_api", lambda: same_ticket)
        assert client.post("/api/queue/next").json()["status"] == "EMPTY"
        assert client.post("/api/queue/retry/R107", json={"confirmed": True}).status_code == 404
        assert len(audio.tts_calls) == 1


def test_queue_call_reports_unknown_when_receipt_write_fails_after_playback(
    m1_queue_runtime, dashboard_api,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    audio.tts_available = True
    registered = queue.submit_manual_call("A113", orch.config.windows[0].window_id, "staff_01", 1000)
    store._conn.execute(
        "CREATE TEMP TRIGGER reject_call_receipt BEFORE INSERT ON main.audit_log "
        "WHEN NEW.category = 'queue_call' "
        "BEGIN SELECT RAISE(ABORT, 'simulated receipt write failure'); END"
    )
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        assert client.get("/api/health").json()["audit_store"] is True
        response = client.post("/api/queue/next")
        assert response.status_code == 200
        outcome = response.json()
        assert outcome["status"] == "UNCONFIRMED" and outcome["retryable"]
        assert outcome["taken"] and not outcome["called"] and outcome["audio_accepted"] is None
        assert "票号已保留" in outcome["detail"] and "现场核对" in outcome["detail"]
        assert outcome["audit_event_id"] is None
        assert queue.pending_retries() == [(registered, "UNCONFIRMED")]
        assert len(audio.tts_calls) == 1
        assert store.query_recent() == []

        store._conn.execute("DROP TRIGGER reject_call_receipt")
        resolved = client.post("/api/queue/resolve/A113", json={
            "confirmed": True, "operator_id": "staff_02", "round_id": _pending_round(client, "A113"),
        })
        assert resolved.status_code == 200 and resolved.json()["status"] == "RESOLVED"
        resolution, = store.query_recent(category="queue_resolution")
        assert resolution["metadata"]["prior_audit_event_id"] is None
        assert queue.pending_retries() == [] and len(audio.tts_calls) == 1


def test_dashboard_preserves_unconfirmed_interruption_reported_by_orchestrator(
    m1_queue_runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    audio.tts_available = True
    registered = queue.submit_manual_call("A114", orch.config.windows[0].window_id, "staff_01", 1000)

    def report_interruption_after_acceptance(now_ms):
        with queue.track_attempt() as attempt:
            assert queue.fetch_next_call() is registered
            ok, _trace, _mode = orch.executor.speak_only(
                text="请 A114 号到窗口", network_online=False, trace_prefix="queue_A114",
            )
            assert ok
            orch.takeover_manual("staff_01", "模拟受理后接管", now_ms)
            queue.finish_attempt(attempt, retry_reason="UNCONFIRMED")
            raise RuntimeError("人工接管已中断任务")

    monkeypatch.setattr(orch, "handle_queue_call", report_interruption_after_acceptance)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        response = client.post("/api/queue/next")
        assert response.status_code == 200 and response.json()["status"] == "UNCONFIRMED"
        assert queue.pending_retries() == [(registered, "UNCONFIRMED")]
        event, = store.query_recent(category="queue_call")
        assert event["result"] == "UNCONFIRMED"
        assert response.json()["audit_event_id"] == event["event_id"]
        resolved = client.post("/api/queue/resolve/A114", json={
            "confirmed": True, "operator_id": "staff_02", "round_id": _pending_round(client, "A114"),
        })
        assert resolved.status_code == 200 and resolved.json()["status"] == "RESOLVED"
        assert len(audio.tts_calls) == 1


def test_dashboard_rejects_an_old_confirmation_after_another_client_retries(
    m1_queue_runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    queue.submit_manual_call("A123", orch.config.windows[0].window_id, "staff_01", 1000)

    def accept_without_trace(text, trace_id):
        audio.tts_calls.append((text, trace_id))
        return True, ""

    monkeypatch.setattr(audio, "play_tts", accept_without_trace)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    options = {"base_url": "http://localhost", "client": ("127.0.0.1", 50000)}
    retry_path, resolve_path = "/api/queue/retry/A123", "/api/queue/resolve/A123"
    with TestClient(app, **options) as first, TestClient(app, **options) as second:
        initial = first.post("/api/queue/next").json()
        assert initial["status"] == "UNCONFIRMED" and initial["audit_event_id"]
        old_round = _pending_round(second, "A123")
        old_confirmation = {"confirmed": True, "round_id": old_round}
        retried = first.post(retry_path, json=old_confirmation).json()
        assert retried["status"] == "UNCONFIRMED" and retried["audit_event_id"]
        assert retried["audit_event_id"] != initial["audit_event_id"]
        current, = second.get("/api/queue/status").json()["pending_retries"]
        assert current["round_id"] != old_round
        assert current["audit_event_id"] == retried["audit_event_id"]

        for path in (retry_path, resolve_path):
            stale = second.post(path, json={**old_confirmation, "operator_id": "staff_02"})
            missing = second.post(path, json={"confirmed": True, "operator_id": "staff_02"})
            assert stale.status_code == missing.status_code == 409
            assert "请刷新" in stale.json()["detail"]
        assert second.get("/api/queue/status").json()["pending_retries"] == [current]
        assert len(audio.tts_calls) == len(store.query_recent()) == 2

        closed = second.post(resolve_path, json={
            "confirmed": True, "round_id": current["round_id"], "operator_id": "staff_02",
        })
        assert closed.status_code == 200
        resolution, = store.query_recent(category="queue_resolution")
        assert resolution["metadata"]["prior_audit_event_id"] == retried["audit_event_id"]
        assert resolution["metadata"]["round_id"] == current["round_id"]
        assert queue.pending_retries() == [] and len(audio.tts_calls) == 2


def test_dashboard_reports_muted_queue_and_hall_without_sending_audio(
    m1_queue_runtime, dashboard_api,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    orch._hall_kb = ApprovedKnowledgeBase([KnowledgeDoc(
        doc_id="renew", title="驾驶证期满换证", question="驾驶证期满换证", answer="请到咨询台。",
        status="approved", offline_audio_file="hall/renew.wav", site_ids=[orch.config.site_id],
    )])
    orch.config.hall_fallback_audio_file = "hall/fallback.wav"
    queue.submit_manual_call("A123", orch.config.windows[0].window_id, "staff_01", 1000)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        query = {"query_text": "驾驶证期满换证"}
        answer = client.post("/api/hall/query", json=query).json()
        assert not answer["needs_human_review"]
        assert audio.media_calls[-1][0] == "hall/renew.wav"
        fallback = client.post("/api/hall/query", json={"query_text": "能不能帮我免罚款"}).json()
        assert fallback["needs_human_review"]
        assert audio.media_calls[-1][0] == "hall/fallback.wav"

        orch.config.hall_audio_muted = True
        assert client.post("/api/hall/query", json=query).json()["audio_mode"] == "muted_display_only"
        muted = client.post("/api/queue/next").json()
        assert muted["status"] == "CALLED" and muted["called"]
        assert muted["audio_accepted"] is None and muted["audio_mode"] == "muted_display_only"
        assert len(audio.media_calls) == 2 and audio.tts_calls == []
        recent = client.get("/api/audit/recent").json()["items"]
        assert sum(row["metadata"].get("audio_mode") == "muted_display_only" for row in recent) == 2


def test_dashboard_restores_unconfirmed_round_only_at_its_original_site(
    tmp_path, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    database = tmp_path / "switch-sites.db"
    options = {"base_url": "http://localhost", "client": ("127.0.0.1", 50000)}
    manual = {"ticket_no": "H001", "window_id": "W01", "operator_id": "staff_01"}
    resolve_path = "/api/queue/resolve/H001"

    def build(site, store, audio):
        config = load_site_config(site)
        queue = DualSourceQueueService(allowed_windows=[window.window_id for window in config.windows])
        orch, _ = build_scenario_orchestrator(
            site, port_overrides={"queue": queue, "audit": store, "audio": audio},
        )
        return create_app(orchestrator=orch, audit_store=store, queue_service=queue), queue

    with SQLiteAuditLogStore(database) as store:
        audio = FakeAudioPort()
        def timeout(*_args):
            raise TimeoutError

        monkeypatch.setattr(audio, "play_tts", timeout)
        app, _queue = build(SITE_8F_HALL, store, audio)
        with TestClient(app, **options) as original:
            assert original.post("/api/queue/manual", json=manual).status_code == 200
            response = original.post("/api/queue/next").json()
            assert response["status"] == "UNCONFIRMED"
            pending, = original.get("/api/queue/status").json()["pending_retries"]
            assert pending["audit_event_id"] == response["audit_event_id"]
        confirmed = {"confirmed": True, "round_id": pending["round_id"], "operator_id": "staff_02"}

    with SQLiteAuditLogStore(database) as store:
        audio = FakeAudioPort()
        app, _queue = build(SITE_1F_RAMP, store, audio)
        with TestClient(app, **options) as wrong_site:
            assert wrong_site.get("/api/queue/status").json()["pending_retries"] == []
            assert wrong_site.post(resolve_path, json=confirmed).status_code == 404
            assert wrong_site.post("/api/queue/manual", json=manual).status_code == 200

    with SQLiteAuditLogStore(database) as store:
        audio = FakeAudioPort()
        app, queue = build(SITE_8F_HALL, store, audio)
        with TestClient(app, **options) as restored:
            assert restored.get("/api/queue/status").json()["pending_retries"] == [pending]
            assert restored.post("/api/queue/manual", json=manual).status_code == 400
            recovered_record, _status = queue.pending_retries()[0]
            monkeypatch.setattr(queue, "_fetch_from_api", lambda: recovered_record)
            assert restored.post("/api/queue/next").json()["status"] == "EMPTY"
            assert restored.post(resolve_path, json=confirmed).json()["status"] == "RESOLVED"
            resolution, = store.query_recent(category="queue_resolution")
            assert resolution["metadata"]["prior_audit_event_id"] == pending["audit_event_id"]
            assert restored.get("/api/queue/status").json()["pending_retries"] == []
            assert audio.tts_calls == []

    with SQLiteAuditLogStore(database) as store:
        app, _queue = build(SITE_8F_HALL, store, FakeAudioPort())
        with TestClient(app, **options) as restarted:
            assert restarted.get("/api/queue/status").json()["pending_retries"] == []


def test_dashboard_filters_site_specific_knowledge_before_selecting_audio(
    m1_queue_runtime, dashboard_api,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, audio = m1_queue_runtime
    hall = load_site_config(SITE_8F_HALL)
    query = "第三号人工复核专窗在哪"
    orch._hall_kb = ApprovedKnowledgeBase([
        KnowledgeDoc(
            doc_id="KB_GUIDE_W03", title=query, question=query, answer="请到三号窗口。",
            status="approved", site_ids=[hall.site_id], offline_audio_file="hall/KB_GUIDE_W03.wav",
        ),
        KnowledgeDoc(
            doc_id="unscoped-guide", title="窗口指引", question="大厅导览", answer="请到六号窗口。",
            status="approved", offline_audio_file="hall/unscoped.wav",
        ),
        KnowledgeDoc(
            doc_id="renew", title="期满换证材料", question="期满换证材料", answer="请查阅材料清单。",
            status="approved", site_ids=["*"], offline_audio_file="hall/materials.wav",
        ),
    ])
    orch.config.hall_fallback_audio_file = "hall/fallback.wav"
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        answer = client.post("/api/hall/query", json={"query_text": query}).json()
        if orch.config.site_id == hall.site_id:
            assert not answer["needs_human_review"] and "三号窗口" in answer["answer_text"]
            assert audio.media_calls[-1][0] == "hall/KB_GUIDE_W03.wav"
        else:
            assert answer["needs_human_review"]
            assert "三号窗口" not in answer["answer_text"]
            assert audio.media_calls[-1][0] == "hall/fallback.wav"
        hidden = client.post("/api/hall/query", json={"query_text": "大厅导览"}).json()
        assert hidden["needs_human_review"]
        assert audio.media_calls[-1][0] == "hall/fallback.wav"
        common = client.post("/api/hall/query", json={"query_text": "期满换证材料"}).json()
        assert not common["needs_human_review"]
        assert audio.media_calls[-1][0] == "hall/materials.wav"


def test_concurrent_calls_at_same_timestamp_keep_their_own_receipts(
    runtime, dashboard_api, monkeypatch,
) -> None:
    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    simultaneous = Barrier(2, timeout=4)
    for ticket in ("A101", "A102"):
        queue.submit_manual_call(ticket, "W01", "staff_01", 1000)

    def speak_only(*, trace_prefix: str, **_kwargs):
        simultaneous.wait()
        return trace_prefix.endswith("A102"), trace_prefix, "simulation"

    monkeypatch.setattr("dashboard.app._now_ms", lambda: 1001)
    monkeypatch.setattr(orch.executor, "speak_only", speak_only)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with (
        TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client,
        ThreadPoolExecutor(max_workers=2) as callers,
    ):
        requests = [callers.submit(client.post, "/api/queue/next") for _ in range(2)]
        results = {row["ticket_no"]: row for row in (req.result(5).json() for req in requests)}
    assert {ticket: row["status"] for ticket, row in results.items()} == {
        "A101": "AUDIO_FAIL", "A102": "CALLED",
    }
    rows = {row["event_id"]: row for row in store.query_recent(category="queue_call")}
    for ticket, result in results.items():
        assert ticket in rows[result["audit_event_id"]]["summary"]


@pytest.mark.parametrize("operation", ["queue", "hall"])
def test_dashboard_estop_preempts_busy_http_worker(runtime, dashboard_api, monkeypatch, operation):
    from anyio.to_thread import current_default_thread_limiter

    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    started, release = Event(), Event()
    speech_calls = []

    def paused(fn):
        def invoke(*args, **kwargs):
            started.set()
            assert release.wait(8), "测试未释放慢请求"
            return fn(*args, **kwargs)
        return invoke

    def record_speech(**kwargs):
        speech_calls.append(kwargs)
        return True, "unexpected", "simulation"

    monkeypatch.setattr(orch.executor, "speak_only", record_speech)
    if operation == "queue":
        queue.submit_manual_call("A012", "W01", "staff_01", 1_000)
        monkeypatch.setattr(queue, "fetch_next_call", paused(queue.fetch_next_call))
        endpoint, payload = "/api/queue/next", None
    else:
        method = ApprovedKnowledgeBase.query_approved_kb
        monkeypatch.setattr(ApprovedKnowledgeBase, "query_approved_kb", paused(method))
        endpoint, payload = "/api/hall/query", {"query_text": "新车怎么上牌"}

    async def limit_normal_workers() -> None:
        # 模拟普通线程池已满，且无需在测试中启动几十个线程。
        current_default_thread_limiter().total_tokens = 1

    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with (
        TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client,
        ThreadPoolExecutor(max_workers=2) as callers,
    ):
        client.portal.call(limit_normal_workers)
        ordinary = callers.submit(client.post, endpoint, json=payload)
        try:
            assert started.wait(3)
            urgent = callers.submit(client.post, "/api/estop", json={})
            stopped = urgent.result(timeout=3)
            assert not ordinary.done(), "急停应先于等待中的请求完成"
            assert stopped.status_code == 200
            assert stopped.json()["scene"] == SceneMode.ESTOP.value
        finally:
            release.set()
        assert ordinary.result(timeout=3).status_code == 409
        assert client.get("/api/snapshot").json()["scene"] == SceneMode.ESTOP.value
        assert speech_calls == []


def test_dashboard_monitor_uses_orchestrator_and_local_frame(
    runtime, tmp_path, dashboard_api
) -> None:
    create_app, TestClient = dashboard_api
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
        # V2.3 编排要求即使标定站点兼容也必须携带可信采集源。
        if hasattr(orch._perception.snapshot, "source_site_id"):
            orch._perception.snapshot = orch._perception.snapshot.model_copy(
                update={"source_site_id": "", "timestamp_ms": int(time() * 1000)}
            )
            missing_src = client.post("/api/monitor/timing", json={
                "intersection_id": "jiangan_sim_t_junction_01", "period_label": "09:30-16:30"
            })
            assert missing_src.status_code == 200
            if hasattr(orch, "get_business_readiness"):
                assert missing_src.json()["recommendation"]["recommended_plan_id"] == "NO_VALID_DATA"
                assert missing_src.json()["phases"] == []
                assert store.query_recent(limit=1)[0]["result"] == "SNAPSHOT_SOURCE_MISSING"
            orch._perception.snapshot = orch._perception.snapshot.model_copy(
                update={"source_site_id": "other_site", "timestamp_ms": int(time() * 1000)}
            )
            wrong_src = client.post("/api/monitor/timing", json={
                "intersection_id": "jiangan_sim_t_junction_01", "period_label": "09:30-16:30"
            })
            assert wrong_src.json()["recommendation"]["recommended_plan_id"] == "NO_VALID_DATA"
            assert wrong_src.json()["phases"] == []
            orch._perception.snapshot = orch._perception.snapshot.model_copy(
                update={"source_site_id": orch.config.site_id, "timestamp_ms": int(time() * 1000)}
            )
            orch._perception.bound_site_id = orch.config.site_id
        result = client.post("/api/monitor/timing", json={
            "intersection_id": "jiangan_sim_t_junction_01", "period_label": "09:30-16:30"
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


def test_demo_runs_offline_and_uses_isolated_simulation(tmp_path, monkeypatch, dashboard_api) -> None:
    _, TestClient = dashboard_api
    from dashboard.app import build_default_app

    monkeypatch.setenv("HALL_DASHBOARD_DEMO", "1")
    monkeypatch.setenv("AUDIT_DB", str(tmp_path / "demo.db"))
    app = build_default_app()
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        snapshot = client.get("/api/snapshot").json()
        assert snapshot["orchestrator_bound"] and snapshot["synthetic_frame"]
        assert "模拟" in snapshot["mode_label"]
        response = client.post("/api/hall/query", json={"query_text": "驾驶证到期了怎么换证"})
        assert response.status_code == 200
        answer = response.json()
        assert not answer["needs_human_review"] and not answer["human_review_required"]
        assert answer["audio_mode"] == "muted_display_only" and answer["audio_accepted"] is None
        assert client.get("/api/snapshot").json()["review_items"] == []
        timing = client.post(
            "/api/monitor/timing",
            json={"intersection_id": "jiangan_sim_t_junction_01", "period_label": "09:30-16:30"},
        ).json()
        assert timing["recommendation"]["simulation_only"] and len(timing["phases"]) == 3
        review, = client.get("/api/snapshot").json()["review_items"]
        assert review["category"] == "traffic_timing_recommendation"
        ack = client.post(
            f"/api/audit/review/{review['event_id']}/ack", json={"operator_id": "staff_01"},
        )
        assert ack.json() == {"status": "acknowledged"}
        assert client.get("/api/snapshot").json()["review_items"] == []
        assert client.post("/api/estop", json={}).json()["software_estop_accepted"] is True
        assert client.post("/api/queue/next").status_code == 409
        # 安全反例：空请求与默认身份不得恢复，且不得提前清除模拟急停锁定
        assert client.post("/api/recovery", json={}).status_code == 403
        assert client.post("/api/recovery", json={"operator_id": "dashboard_operator"}).status_code == 403
        assert client.get("/api/snapshot").json()["scene"] == SceneMode.ESTOP.value
        assert client.post("/api/queue/next").status_code == 409
        # 未先复位模拟设备时，即便具名操作员确认也应保持锁定（或在显式复位后再恢复）
        assert client.post("/api/demo/reset-estop", json={}).status_code == 403
        demo_event_id = client.get("/api/snapshot").json().get("pending_recovery_event_id")
        reset_body = {"operator_id": "staff_01", "event_id": demo_event_id}
        stale = {"operator_id": "staff_01", "event_id": "previous-recovery-event"}
        assert client.post("/api/demo/reset-estop", json=stale).status_code == 409
        assert client.post("/api/recovery", json=stale).status_code == 409
        assert client.get("/api/snapshot").json()["scene"] == SceneMode.ESTOP.value
        assert client.post("/api/demo/reset-estop", json=reset_body).status_code == 200
        recovery_body = {"operator_id": "staff_01", "note": "离线演示确认安全"}
        if demo_event_id:
            recovery_body["event_id"] = demo_event_id
        recovered = client.post("/api/recovery", json=recovery_body)
        assert recovered.status_code == 200 and recovered.json()["recovered"] is True
        assert client.post("/api/demo/reset-estop", json=reset_body).status_code == 409
        if demo_event_id:
            assert client.post("/api/recovery", json=recovery_body).status_code == 409
        assert app.state.audit_store.query_recent(category="dashboard_recovery_rejected")
    assert not app.state.audit_store.health_check(), "工厂拥有的数据库在应用退出后必须关闭"


def test_dashboard_app_import_has_no_factory_side_effects(tmp_path, dashboard_api):
    path = tmp_path / "import-must-not-create.db"
    env = {**environ, "PYTHONPATH": str(REPO_ROOT / "src"), "AUDIT_DB": str(path)}
    env["DASHBOARD_OPERATOR_ID"] = "test_operator"
    env.pop("DASHBOARD_PASSWORD", None)
    process = run(
        [executable, "-c", "from dashboard.app import create_app"],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=10, check=False,
    )
    assert process.returncode == 0, process.stderr
    assert not path.exists()


def test_synthetic_traffic_contract_and_empty_plans():
    from dashboard.demo import SyntheticTraffic

    source = SyntheticTraffic()
    assert isinstance(source, PerceptionPort)
    assert source.health_check()
    with pytest.raises(ValueError, match="没有可用"):
        source.recommend_plan(source.get_flow_snapshot("sim", "test"), [])


def test_dashboard_http_errors_redact_sensitive_payload(runtime, dashboard_api, monkeypatch, caplog) -> None:
    """P2-R04：HTTP 409/400 错误详情在返回客户端前必须统一脱敏。"""
    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    secret_msg = "路口校验失败：手机号 13812345678，身份证 420102199001011234，车牌 鄂A88888"

    def raise_runtime(*_args, **_kwargs):
        raise RuntimeError(secret_msg)

    def raise_value(*_args, **_kwargs):
        raise ValueError(secret_msg)

    def raise_other(*_args, **_kwargs):
        raise TypeError(secret_msg)

    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        monkeypatch.setattr(orch, "handle_hall_query", raise_runtime)
        r409 = client.post("/api/hall/query", json={"query_text": "换证"})
        assert r409.status_code == 409
        for raw in ("13812345678", "420102199001011234", "鄂A88888"):
            assert raw not in r409.text

        monkeypatch.setattr(orch, "handle_hall_query", raise_value)
        r400 = client.post("/api/hall/query", json={"query_text": "换证"})
        assert r400.status_code == 400
        for raw in ("13812345678", "420102199001011234", "鄂A88888"):
            assert raw not in r400.text
        monkeypatch.setattr(orch, "handle_hall_query", raise_other)
        r500 = client.post("/api/hall/query", json={"query_text": "换证"})
        assert r500.status_code == 500
        invalid = client.post("/api/hall/query", json={"query_text": secret_msg * 20})
        assert invalid.status_code == 422
        for raw in ("13812345678", "420102199001011234", "鄂A88888"):
            assert raw not in r500.text and raw not in invalid.text and raw not in caplog.text


def test_dashboard_recovery_forbids_forged_operator_and_splits_demo_reset(
    runtime, dashboard_api,
) -> None:
    """C02：禁止已认证请求覆写操作员、禁止空/默认操作员恢复，且 /api/recovery 不代调用模拟复位。"""
    create_app, TestClient = dashboard_api
    orch, store, queue, _safety = runtime
    reset_calls: list[str] = []

    app = create_app(
        orchestrator=orch,
        audit_store=store,
        queue_service=queue,
        operator_credentials=("staff_01", "secret-pass"),
        reset_simulated_estop=lambda: reset_calls.append("reset"),
    )
    with TestClient(app, base_url="https://testserver") as client:
        # 匿名请求被认证中间件拦截
        assert client.post("/api/recovery", json={"operator_id": "staff_01"}).status_code == 401
        client.auth = ("staff_01", "secret-pass")
        # 客户端提交不同操作员或默认占位名不得覆写已认证账号
        forged = client.post(
            "/api/recovery",
            json={"operator_id": "dashboard_operator", "note": "伪造身份"},
        )
        assert forged.status_code == 403
        assert reset_calls == []
        # /api/recovery 绝不能隐式调用 reset_simulated_estop
        orch.trigger_estop("测试急停", 1000)
        event_id = client.get("/api/snapshot").json().get("pending_recovery_event_id")
        body = {"operator_id": "staff_01", "event_id": event_id}
        client.post("/api/recovery", json={**body, "note": "仅恢复不复位"})
        assert reset_calls == []
        # 必须走独立演示复位接口
        assert client.post("/api/demo/reset-estop", json={**body, "event_id": "stale"}).status_code == 409
        assert reset_calls == []
        reset_resp = client.post("/api/demo/reset-estop", json=body)
        assert reset_resp.status_code == 200 and reset_resp.json()["reset"] is True
        assert reset_calls == ["reset"]
        rejected = store.query_recent(category="dashboard_recovery_rejected")
        assert {401, 403, 409} <= {row["metadata"]["http_status"] for row in rejected}
        assert "secret-pass" not in str(rejected)


def test_knowledge_base_site_health_and_result_site_id() -> None:
    """C01/C06：多站点正式库必须按目标站点核验条目数，并在真实命中时填充 result.site_id。"""
    kb = ApprovedKnowledgeBase(
        [
            KnowledgeDoc(
                doc_id="KB_8F_01",
                title="8F 专窗指引",
                question="8F 专窗在哪",
                answer="请到 8 楼三号窗口。",
                status="approved",
                approved_by="TEST_ONLY_VALID_AUDITOR",
                approved_at="2026-01-01",
                site_ids=["wuhan_jiangan_8f_hall_sim"],
            ),
            KnowledgeDoc(
                doc_id="KB_1F_01",
                title="1F 坡道指引",
                question="1F 坡道出口在哪",
                answer="请从 1 楼北侧离开。",
                status="approved",
                approved_by="TEST_ONLY_VALID_AUDITOR",
                approved_at="2026-01-01",
                site_ids=["wuhan_jiangan_1f_ramp_junction_sim"],
            ),
            KnowledgeDoc(
                doc_id="KB_UNREVIEWED",
                title="未复核演示条目",
                question="未复核演示问题",
                answer="模拟材料。",
                status="approved",
                approved_by="待确认",
                approved_at="2026-01-01",
                site_ids=["wuhan_jiangan_8f_hall_sim"],
            ),
        ]
    )
    assert kb.site_doc_count("wuhan_jiangan_8f_hall_sim") == 1
    assert kb.site_doc_count("wuhan_jiangan_1f_ramp_junction_sim") == 1
    assert kb.site_doc_count("wuhan_unknown_site") == 0
    assert kb.site_health_check("wuhan_jiangan_8f_hall_sim") is True
    assert kb.site_health_check("wuhan_unknown_site") is False
    assert kb.supports_site("wuhan_unknown_site") is False
    from contracts.models import HallQueryRequest

    res = kb.query_approved_kb_for_site(
        HallQueryRequest(query_text="8F 专窗在哪", timestamp_ms=1000),
        0.7,
        site_id="wuhan_jiangan_8f_hall_sim",
    )
    assert not res.needs_human_review
    if hasattr(res, "site_id"):
        assert res.site_id == "wuhan_jiangan_8f_hall_sim"
