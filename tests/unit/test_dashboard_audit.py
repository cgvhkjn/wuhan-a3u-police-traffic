"""04-02 本地审计日志与复核看板后端的单元测试（汪佩琦）。"""

from __future__ import annotations

from pathlib import Path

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
    with TestClient(app) as test_client:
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