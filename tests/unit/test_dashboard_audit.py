"""04-02 本地审计日志与复核看板后端的单元测试（汪佩琦）。"""

from __future__ import annotations

import base64
from pathlib import Path
from threading import Event, Thread

import pytest

pytest.importorskip("fastapi", reason="看板后端测试需要 fastapi")
pytest.importorskip("httpx", reason="FastAPI TestClient 依赖 httpx")

from fastapi.testclient import TestClient

from contracts.models import AuditLogEntry, SceneMode
from contracts.ports import AuditLogPort
from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore
from hall_service import DualSourceQueueService, load_default_knowledge_base

REPO_ROOT = Path(__file__).resolve().parents[2]


def _entry(event_id: str, ts: int = 1_000, **kwargs: object) -> AuditLogEntry:
    payload = {
        "event_id": event_id,
        "timestamp_ms": ts,
        "site_id": "wuhan_jiangan_template",
        "scene": SceneMode.HALL_SERVICE,
        "category": "hall_query",
        "summary": "大厅咨询：驾驶证期满换证",
        "result": "ANSWERED",
        "metadata": {"confidence": 0.82, "docs": ["DL-RENEW-EXPIRY"]},
    }
    payload.update(kwargs)
    return AuditLogEntry(**payload)


@pytest.fixture()
def store(tmp_path: Path) -> SQLiteAuditLogStore:
    db = SQLiteAuditLogStore(tmp_path / "audit.db")
    yield db
    db.close()


# ---- SQLiteAuditLogStore -------------------------------------------------


def test_store_satisfies_port_contract(store: SQLiteAuditLogStore) -> None:
    assert isinstance(store, AuditLogPort)
    assert store.health_check() is True


def test_append_is_idempotent_by_event_id(store: SQLiteAuditLogStore) -> None:
    assert store.append_event(_entry("evt-1")) is True
    assert store.append_event(_entry("evt-1")) is False, "同一 event_id 不得产生重复记录"
    assert store.stats()["total"] == 1


def test_pending_and_sync_flow(tmp_path: Path) -> None:
    uploaded: list[list[dict]] = []

    def syncer(payload: list[dict]) -> bool:
        uploaded.append(payload)
        return True

    db = SQLiteAuditLogStore(tmp_path / "audit.db", syncer=syncer)
    try:
        db.append_event(_entry("evt-1", 1_000))
        db.append_event(_entry("evt-2", 2_000, human_review_required=True))
        assert db.pending_count() == 2
        assert db.stats()["human_review"] == 1

        assert db.sync_pending() == 2
        assert db.pending_count() == 0
        assert len(uploaded) == 1 and len(uploaded[0]) == 2
        assert db.sync_pending() == 0
    finally:
        db.close()


def test_sync_failure_keeps_records(tmp_path: Path) -> None:
    def broken(_payload: list[dict]) -> bool:
        raise ConnectionError("网络中断")

    db = SQLiteAuditLogStore(tmp_path / "audit.db", syncer=broken)
    try:
        db.append_event(_entry("evt-1"))
        assert db.sync_pending() == 0
        assert db.pending_count() == 1, "补传失败不得删除本地留痕"
    finally:
        db.close()


def test_concurrent_sync_sends_batch_once(tmp_path: Path) -> None:
    entered, release = Event(), Event()
    calls = []

    def sender(payload):
        calls.append([row["event_id"] for row in payload])
        entered.set()
        return release.wait(2)

    with SQLiteAuditLogStore(tmp_path / "audit.db", syncer=sender) as db:
        db.append_event(_entry("evt-1"))
        worker = Thread(target=db.sync_pending)
        worker.start()
        try:
            assert entered.wait(2)
            assert db.sync_pending() == 0
            assert db.append_event(_entry("evt-2"))
        finally:
            release.set()
            worker.join(2)
        assert calls == [["evt-1"]]
        assert db.pending_count() == 1


def test_dashboard_retries_after_disconnect(tmp_path: Path) -> None:
    from time import monotonic, sleep

    deliveries = []

    def sender(payload):
        deliveries.append([row["event_id"] for row in payload])
        return len(deliveries) > 1

    with SQLiteAuditLogStore(tmp_path / "audit.db", syncer=sender) as db:
        db.append_event(_entry("evt-1"))
        with TestClient(
            create_app(audit_store=db, sync_interval_s=0.01),
            base_url="http://localhost", client=("127.0.0.1", 50000),
        ):
            deadline = monotonic() + 2
            while db.pending_count() and monotonic() < deadline:
                sleep(0.01)
        assert deliveries == [["evt-1"], ["evt-1"]]
        assert db.pending_count() == 0


def test_receiver_stays_idempotent_if_ack_is_lost_then_sender_restarts(tmp_path) -> None:
    with SQLiteAuditLogStore(tmp_path / "receiver.db") as receiver:
        attempts = []

        def send(batch):
            attempts.append([row["event_id"] for row in batch])
            for row in batch:
                receiver.append_event(AuditLogEntry.model_validate(row))
            if len(attempts) == 1:
                raise ConnectionError("接收端已落盘，但发送端未收到确认")
            return True

        local_db = tmp_path / "sender.db"
        with SQLiteAuditLogStore(local_db, syncer=send) as sender:
            sender.append_event(_entry("evt-1"))
            assert sender.sync_pending() == 0
            assert sender.pending_count() == 1
        with SQLiteAuditLogStore(local_db, syncer=send) as sender:
            assert sender.sync_pending() == 1
            assert sender.pending_count() == 0
        assert attempts == [["evt-1"], ["evt-1"]]
        assert receiver.stats()["total"] == 1


def test_sync_without_syncer_is_offline_noop(store: SQLiteAuditLogStore) -> None:
    store.append_event(_entry("evt-1"))
    assert store.sync_pending() == 0
    assert store.pending_count() == 1


def test_query_recent_orders_desc_and_keeps_metadata(store: SQLiteAuditLogStore) -> None:
    store.append_event(_entry("evt-old", 1_000))
    store.append_event(_entry("evt-new", 9_000, category="queue_call", metadata={"a": {"b": 1}}))
    rows = store.query_recent(limit=10)
    assert [r["event_id"] for r in rows] == ["evt-new", "evt-old"]
    assert rows[0]["metadata"] == {"a": {"b": 1}}
    assert rows[0]["synced"] is False
    assert store.query_recent(limit=10, only_pending=True)[0]["event_id"] == "evt-new"
    assert store.query_recent(limit=10, category="queue_call")[0]["category"] == "queue_call"


def test_health_check_false_after_close(tmp_path: Path) -> None:
    db = SQLiteAuditLogStore(tmp_path / "audit.db")
    db.close()
    assert db.health_check() is False


# ---- 看板后端 -------------------------------------------------------------


@pytest.fixture()
def client(tmp_path: Path) -> TestClient:
    db = SQLiteAuditLogStore(tmp_path / "audit.db")
    app = create_app(
        audit_store=db,
        knowledge_base=load_default_knowledge_base(),
        queue_service=DualSourceQueueService(allowed_windows={"1", "3"}),
    )
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as test_client:
        yield test_client
    db.close()


def test_dashboard_page_and_health(client: TestClient) -> None:
    page = client.get("/")
    assert page.status_code == 200
    assert "复核看板" in page.text
    assert "/ws/live" in page.text, "大屏需要实时通道"

    health = client.get("/api/health").json()
    assert health["status"] == "ok"
    assert health["orchestrator_bound"] is False
    assert health["kb_docs"] >= 15


def test_readonly_mode_rejects_robot_actions(client: TestClient) -> None:
    resp = client.post("/api/hall/query", json={"query_text": "驾驶证到期了怎么换证"})
    assert resp.status_code == 503
    assert "编排器未装配" in resp.json()["detail"]
    assert client.post("/api/estop", json={}).status_code == 503


def test_manual_queue_and_audit_endpoints(client: TestClient) -> None:
    ok = client.post(
        "/api/queue/manual",
        json={"ticket_no": "A012", "window_id": "3", "operator_id": "staff_01"},
    )
    assert ok.status_code == 200
    assert ok.json()["pending_manual"] == 1

    bad = client.post(
        "/api/queue/manual",
        json={"ticket_no": "张三", "window_id": "3", "operator_id": "staff_01"},
    )
    assert bad.status_code == 400

    status = client.get("/api/queue/status").json()
    assert status["api_enabled"] is False
    assert status["pending_manual"] == 1

    recent = client.get("/api/audit/recent").json()
    assert recent["stats"]["total"] == 0
    assert client.post("/api/audit/sync").json()["synced"] == 0


def test_snapshot_degrades_gracefully(client: TestClient) -> None:
    snap = client.get("/api/snapshot").json()
    assert snap["scene"] == "UNBOUND"
    assert snap["pending_audit_logs"] == 0


def test_audit_ack_persists_once_and_omits_query_original(tmp_path) -> None:
    db_path = tmp_path / "audit.db"
    original = _entry("pending", summary="内部测试自由输入", human_review_required=True)
    deliveries = []

    def receive(batch):
        deliveries.extend(batch)
        return True

    with SQLiteAuditLogStore(db_path) as db:
        assert db.append_event(original)
        assert db.query_recent(only_review=True)[0]["summary"] == "大厅咨询（已省略原文）"
        assert db.acknowledge_review("pending", "staff_01", 2000) == "acknowledged"
        assert db.acknowledge_review("pending", "staff_02", 3000) == "already_acknowledged"
    with SQLiteAuditLogStore(db_path, syncer=receive) as db:
        assert db.query_recent(only_review=True) == []
        assert db.stats()["human_review"] == 0
        assert db.sync_pending() == 2
        assert [event["event_id"] for event in deliveries] == ["pending", "review_ack:pending"]
        assert deliveries[1]["human_annotation"] == "staff_01"
        assert "内部测试自由输入" not in str(deliveries)


def test_remote_operator_requires_https_credentials_and_same_origin() -> None:
    from starlette.websockets import WebSocketDisconnect

    queue = DualSourceQueueService(allowed_windows={"W01"})
    app = create_app(queue_service=queue, operator_credentials=("staff_01", "demo-test-key"))
    with TestClient(app, base_url="https://dashboard.local") as client:
        assert client.get("/").status_code == 401
        assert client.get("/", auth=("staff_01", "invalid")).status_code == 401
        assert client.get("http://dashboard.local/").status_code == 403
        with pytest.raises(WebSocketDisconnect), client.websocket_connect(
            "wss://dashboard.local/ws/live"
        ):
            pass
        payload = {"ticket_no": "A012", "window_id": "W01", "operator_id": "staff_fake"}
        auth = ("staff_01", "demo-test-key")
        assert client.post(
            "/api/queue/manual", json=payload, auth=auth,
            headers={"Origin": "https://another.local"},
        ).status_code == 403
        accepted = client.post("/api/queue/manual", json=payload, auth=auth)
        assert accepted.status_code == 200
        assert accepted.json()["operator_id"] == "staff_01"
        assert accepted.headers["cache-control"] == "no-store"
        auth_header = "Basic " + base64.b64encode(b"staff_01:demo-test-key").decode()
        with client.websocket_connect(
            "wss://dashboard.local/ws/live",
            headers={"Authorization": auth_header, "Origin": "https://dashboard.local"},
        ) as live:
            assert live.receive_json()["queue_pending"] == 1


def test_unconfigured_dashboard_is_local_only() -> None:
    with TestClient(create_app(), base_url="http://dashboard.local") as client:
        assert client.get("/api/health").status_code == 403
    with TestClient(
        create_app(), base_url="http://not-loopback.local", client=("127.0.0.1", 50000)
    ) as client:
        assert client.get("/").status_code == 403
