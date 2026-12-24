"""04-02 本地审计日志与复核看板后端的单元测试（汪佩琦）。"""

from __future__ import annotations

import base64
import json
import sqlite3
from os import environ
from pathlib import Path
from subprocess import run
from sys import executable
from threading import Event, Thread
from uuid import UUID

import pytest

from contracts.models import AuditLogEntry, SceneMode
from contracts.ports import AuditLogPort
from dashboard.audit_store import AuditConflictError, SQLiteAuditLogStore, replay_entries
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


@pytest.fixture()
def dashboard_api():
    pytest.importorskip("fastapi", reason="HTTP 看板用例需要 FastAPI")
    pytest.importorskip("httpx", reason="FastAPI TestClient 依赖 httpx")
    from fastapi.testclient import TestClient

    from dashboard.app import create_app

    return create_app, TestClient


# ---- SQLiteAuditLogStore -------------------------------------------------


def test_store_satisfies_port_contract(store: SQLiteAuditLogStore) -> None:
    assert isinstance(store, AuditLogPort)
    assert store.health_check() is True


@pytest.mark.parametrize("trusted", [True, False], ids=["trusted", "unrelated"])
def test_recovery_keeps_the_claim_and_receipt_before_settlement(tmp_path: Path, trusted: bool) -> None:
    database = tmp_path / "audit.db"
    queue = DualSourceQueueService(allowed_windows=["W01"])
    with SQLiteAuditLogStore(database) as store:
        entry = _entry("evt-uncertain", category="queue_call", result="UNCONFIRMED")
        queue.bind_recovery_store(entry.site_id, store)
        record = queue.submit_manual_call("H001", "W01", "staff_01", 1000)
        with queue.track_attempt(require_receipt=True) as attempt, store.capture_queue_receipts(attempt):
            assert queue.fetch_next_call() is record
            if trusted:
                entry = entry.model_copy(update={
                    "event_id": "evt_123456789abc",
                    "metadata": {
                        "ticket_no": record.ticket_no, "window_id": record.window_id,
                        "source": record.source.value, "round_id": attempt.round_id,
                    },
                })
            with SQLiteAuditLogStore(database) as reopened:
                before, = reopened.load_queue_recovery(entry.site_id)
                assert before.record == record and before.status == "UNCONFIRMED"
                assert before.round_id == attempt.round_id and before.audit_event_id is None
                assert store.append_event(entry)
                after, = reopened.load_queue_recovery(entry.site_id)
                assert after.round_id == before.round_id
                assert after.audit_event_id == (entry.event_id if trusted else None)


def test_recovery_imports_identifiable_legacy_tickets_once(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    fields = {"category": "queue_call", "result": "UNCONFIRMED",
              "metadata": {"source": "manual", "window_id": "W01"}}
    with SQLiteAuditLogStore(path) as store:
        opening = _entry("evt-old", summary="叫号 H001 -> 一号窗口", **fields)
        store.append_event(opening)
        store.append_event(_entry("evt-resolved", summary="叫号 H002 -> 一号窗口", **fields))
        store.append_event(_entry(
            "evt-closed", category="queue_resolution", result="RESOLVED", metadata={"ticket_no": "H002"},
        ))
        pending, = store.load_queue_recovery(opening.site_id)
        assert pending.record.ticket_no == "H001" and pending.audit_event_id == opening.event_id
        assert pending.round_id and store.load_queue_recovery("other-site") == []
        store.settle_queue_round(opening.site_id, "H001", pending.round_id, None)

    with SQLiteAuditLogStore(path) as store:
        assert store.load_queue_recovery(opening.site_id) == []


@pytest.mark.parametrize("fault", [None, "duplicate", "missing-row", "wrong-event"])
def test_queue_settlement_is_outermost_and_rechecks_sqlite(store, monkeypatch, fault) -> None:
    queue = DualSourceQueueService(allowed_windows=["W01"])
    queue.bind_recovery_store("wuhan_jiangan_template", store)
    queue.submit_manual_call("H001", "W01", "staff_01", 1000)
    settled = []
    original = store.settle_queue_round

    def count(*args, **kwargs):
        settled.append(args[2])
        return original(*args, **kwargs)

    monkeypatch.setattr(store, "settle_queue_round", count)
    with queue.track_attempt() as attempt:
        assert queue.fetch_next_call() is not None
        with queue.track_attempt() as inner:
            assert inner is attempt
            entry = _entry(
                "evt_123456789abc", category="queue_call", result="CALLED",
                metadata={"ticket_no": "H001", "window_id": "W01", "source": "manual", "round_id": attempt.round_id},
            )
            assert store.append_event(entry)
            if fault == "duplicate":
                assert not store.append_event(entry)
            if fault == "missing-row":
                store._conn.execute("DELETE FROM audit_log WHERE event_id = ?", (entry.event_id,))
                store._conn.commit()
            queue.finish_attempt(
                attempt, receipt_confirmed=True,
                audit_event_id="evt_abcdefabcdef" if fault == "wrong-event" else entry.event_id,
            )
            assert settled == [] and queue.recent_calls() == {} and queue.pending_retry_details() == []
        assert settled == []
    assert settled == [attempt.round_id]
    if fault is None:
        assert queue.recent_calls() == {"H001": 1000}
    else:
        pending, = queue.pending_retry_details()
        assert pending.status == "UNCONFIRMED" and pending.audit_event_id is None
        assert queue.recent_calls() == {}


@pytest.mark.parametrize("site_id", ["1f", "8f"])
def test_verified_references_survive_a_new_process_without_trusting_forged_fields(
    tmp_path, monkeypatch, site_id,
) -> None:
    database = tmp_path / "audit.db"
    round_id = "7b827719947446099026f0b47b4e530c"
    event_id = "evt_a13812345678"
    monkeypatch.setattr("hall_service.queue_service.uuid4", lambda: UUID(round_id))
    queue = DualSourceQueueService(allowed_windows=["W01"])
    call = _entry(
        event_id, site_id=site_id, category="queue_call", result="UNCONFIRMED",
        summary="叫号 H001 -> 一号窗口", human_review_required=True,
        metadata={"source": "manual", "window_id": "W01"},
    )
    with SQLiteAuditLogStore(database) as store:
        queue.bind_recovery_store(site_id, store)
        queue.submit_manual_call("H001", "W01", "staff_01", 1000)
        with queue.track_attempt(require_receipt=True) as attempt, store.capture_queue_receipts(attempt):
            record = queue.fetch_next_call()
            assert store.append_event(call)
            queue.finish_attempt(
                attempt, retry_reason="UNCONFIRMED", receipt_confirmed=True, audit_event_id=event_id,
            )
        def make_resolution(_pending):
            return _entry(
                "resolution", 1100, site_id=site_id, category="queue_resolution", result="RESOLVED",
                metadata={"ticket_no": "H001", "note": "tel13812345678"},
            )

        assert queue.resolve_retry_round("H001", round_id, make_resolution) == record
        assert store.acknowledge_review(event_id, "staff_02", 1200) == "acknowledged"
        assert store.append_event(_entry(
            "forged", 1300, site_id=site_id, category="queue_resolution", result="RESOLVED",
            metadata={"round_id": round_id, "prior_audit_event_id": event_id},
        ))
        # 模拟旧库行，回读仍须校验来源，即使库内保留了未脱敏的伪造字段。
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = 'forged'",
            (json.dumps({"round_id": round_id, "prior_audit_event_id": event_id}),),
        )
        store._conn.commit()

    script = """
import json
import sys
from dashboard.audit_store import SQLiteAuditLogStore

sent = []
with SQLiteAuditLogStore(sys.argv[1], syncer=lambda batch: sent.extend(batch) or True) as db:
    history = db.query_recent(include_review_status=True)
    pending = db.pending_entries()
    assert db.sync_pending() == len(pending)
    assert db.sync_pending() == 0
    print(json.dumps([history, pending, sent], ensure_ascii=False))
"""
    child = run(
        [executable, "-c", script, str(database)], cwd=REPO_ROOT,
        env={**environ, "PYTHONPATH": str(REPO_ROOT / "src"), "PYTHONUTF8": "1"},
        capture_output=True, encoding="utf-8", check=True, timeout=15,
    )
    for rows in json.loads(child.stdout):
        by_id = {item["event_id"]: item for item in rows}
        meta = by_id["resolution"]["metadata"]
        assert meta["round_id"] == round_id and meta["prior_audit_event_id"] == event_id
        assert meta["note"] == "tel[已脱敏]"
        assert by_id[f"review_ack:{event_id}"]["metadata"]["reviewed_event_id"] == event_id
        assert by_id["forged"]["metadata"] == {
            "round_id": "7b[已脱敏]f0b47b4e530c", "prior_audit_event_id": "evt_a[已脱敏]",
        }
        assert all("created_at_ms" in row and not any(k.startswith("verified_") for k in row) for row in rows)


def test_dashboard_review_ack_rolls_back_conflicts_and_storage_failures(store, dashboard_api) -> None:
    create_app, TestClient = dashboard_api
    original = _entry("evt_a13812345678", human_review_required=True)
    ack_event = f"review_ack:{original.event_id}"
    assert store.append_event(original)
    assert store.append_event(_entry(ack_event, site_id="other-site", category="review_ack", result="FAILED"))
    app = create_app(audit_store=store, audit_site_id=original.site_id)
    path = f"/api/audit/review/{original.event_id}/ack"
    operator = {"operator_id": "staff_01"}
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        assert client.post(path, json=operator).status_code == 409
        assert store.stats()["human_review"] == 1
        assert store.query_recent(category="review_ack")[0]["result"] == "FAILED"

        with store._conn:
            store._conn.execute("DELETE FROM audit_log WHERE event_id = ?", (ack_event,))
            store._conn.execute(
                "CREATE TEMP TRIGGER reject_ack BEFORE INSERT ON audit_log "
                "WHEN NEW.category = 'review_ack' BEGIN SELECT RAISE(ABORT, 'test'); END"
            )
        assert client.post(path, json=operator).status_code == 503
        assert store.stats()["human_review"] == 1
        with store._conn:
            store._conn.execute("DROP TRIGGER reject_ack")

        assert client.post(path, json=operator).json()["status"] == "acknowledged"
        assert client.post(path, json=operator).json()["status"] == "already_acknowledged"
        assert store.stats()["human_review"] == 0
        ack, = store.query_recent(category="review_ack")
        assert ack["metadata"]["reviewed_event_id"] == original.event_id


def test_repeat_acknowledges_a_regular_event_with_a_redacted_identifier(store, dashboard_api) -> None:
    create_app, TestClient = dashboard_api
    original = _entry("manual_13812345678", human_review_required=True)
    assert store.append_event(original)
    app = create_app(audit_store=store, audit_site_id=original.site_id)
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        path = f"/api/audit/review/{original.event_id}/ack"
        body = {"operator_id": "staff_01"}
        assert client.post(path, json=body).json() == {"status": "acknowledged"}
        assert client.post(path, json=body).json() == {"status": "already_acknowledged"}
    ack, = store.query_recent(category="review_ack")
    assert ack["metadata"] == {"reviewed_event_id": "manual_[已脱敏]"}


@pytest.mark.parametrize(
    "metadata",
    ['{"reviewed_event_id":"evt_bbbbbbbbbbbb"}', "{}", "{", "[]", b"\xff"],
)
def test_repeat_rejects_damaged_raw_review_metadata_without_writing(store, dashboard_api, metadata) -> None:
    create_app, TestClient = dashboard_api
    event_id = "evt_a13812345678"
    assert store.append_event(_entry(event_id, human_review_required=True))
    assert store.acknowledge_review(event_id, "staff_01", 2000) == "acknowledged"
    with store._conn:
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = ?", (metadata, f"review_ack:{event_id}"),
        )
    before = store._conn.total_changes
    app = create_app(audit_store=store, audit_site_id="wuhan_jiangan_template")
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        response = client.post(f"/api/audit/review/{event_id}/ack", json={"operator_id": "staff_01"})
    assert response.status_code == 409
    assert store._conn.total_changes == before
    row, = store.query_recent(category="review_ack")
    expected = "evt_bbbbbbbbbbbb" if isinstance(metadata, str) and "bbbb" in metadata else None
    if isinstance(row["metadata"], dict):
        assert row["metadata"].get("reviewed_event_id") == expected


@pytest.mark.parametrize("event_id", ["evt_a13812345678", "evt_bbbbbbbbbbbb"])
def test_repeat_distinguishes_legacy_ack_from_missing_required_reference(tmp_path, event_id) -> None:
    path = tmp_path / "audit.db"
    ack_id = f"review_ack:{event_id}"
    with SQLiteAuditLogStore(path) as store:
        assert store.append_event(_entry(event_id, human_review_required=True))
        # 模拟旧版本的确认记录，正文使用该版本的普通脱敏规则。
        assert store.append_event(_entry(
            ack_id, category="review_ack", result="ACKNOWLEDGED", metadata={"reviewed_event_id": event_id},
        ))
        with store._conn:
            store._conn.execute("INSERT INTO review_ack VALUES (?, 'staff_01', 1000)", (event_id,))
    with SQLiteAuditLogStore(path) as store:
        assert store.acknowledge_review(event_id, "staff_01", 2000) == "already_acknowledged"
        with store._conn:
            store._conn.execute("DELETE FROM review_ack WHERE event_id = ?", (event_id,))
            store._conn.execute("DELETE FROM audit_log WHERE event_id = ?", (ack_id,))
        assert store.acknowledge_review(event_id, "staff_01", 3000) == "acknowledged"
        with store._conn:
            store._conn.execute("DELETE FROM audit_reference WHERE event_id = ?", (ack_id,))
    with SQLiteAuditLogStore(path) as store, pytest.raises(AuditConflictError, match="存在冲突"):
        store.acknowledge_review(event_id, "staff_01", 4000)


def test_audit_only_exports_declared_columns_when_sqlite_schema_has_extra_fields(tmp_path, dashboard_api) -> None:
    create_app, TestClient = dashboard_api
    sent = []
    with SQLiteAuditLogStore(tmp_path / "audit.db", syncer=lambda batch: sent.extend(batch) or True) as store:
        assert store.append_event(_entry("coverage", human_review_required=True))
        fields = set(store.query_recent()[0])
        with store._conn:
            store._conn.execute("ALTER TABLE audit_log ADD COLUMN phone TEXT")
            store._conn.execute("ALTER TABLE audit_log ADD COLUMN citizen_id TEXT")
            store._conn.execute("ALTER TABLE audit_log ADD COLUMN plate TEXT")
            store._conn.execute(
                "UPDATE audit_log SET phone = ?, citizen_id = ?, plate = ?",
                ("13812345678", "827719947446099026", "鄂A00000"),
            )
        app = create_app(
            audit_store=store, audit_site_id="wuhan_jiangan_template",
            live_interval_s=0.5, sync_interval_s=0,
        )
        with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
            history, = client.get("/api/audit/recent").json()["items"]
            assert set(history) == fields | {"review_acknowledged"}
            with client.websocket_connect("ws://localhost/ws/live") as live:
                assert live.receive_json()["recent"] == [history]
        assert set(store.query_recent()[0]) == fields
        assert set(store.pending_entries()[0]) == fields
        assert store.sync_pending() == 1
        assert set(sent[0]) == fields


def test_audit_reads_queue_references_only_when_each_field_matches_raw_metadata(store) -> None:
    original_round = "7b827719947446099026f0b47b4e530c"
    original_prior = "evt_a13812345678"
    masked_round, masked_prior = "7b[已脱敏]f0b47b4e530c", "evt_a[已脱敏]"
    assert store.append_event(_entry("resolved", category="queue_resolution", result="RESOLVED"))
    with store._conn:
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = 'resolved'",
            (json.dumps({"round_id": original_round, "prior_audit_event_id": original_prior}),),
        )
        store._conn.execute(
            "INSERT INTO audit_reference (event_id, round_id, prior_audit_event_id) VALUES ('resolved', ?, ?)",
            (original_round, original_prior),
        )
    assert store.query_recent()[0]["metadata"] == {
        "round_id": original_round, "prior_audit_event_id": original_prior,
    }

    with store._conn:
        store._conn.execute("UPDATE audit_reference SET round_id = ? WHERE event_id = 'resolved'", ("a" * 32,))
    assert store.query_recent()[0]["metadata"] == {
        "round_id": masked_round, "prior_audit_event_id": original_prior,
    }
    with store._conn:
        store._conn.execute(
            "UPDATE audit_reference SET round_id = ?, prior_audit_event_id = ? WHERE event_id = 'resolved'",
            (original_round, "evt_bbbbbbbbbbbb"),
        )
    assert store.pending_entries()[0]["metadata"] == {
        "round_id": original_round, "prior_audit_event_id": masked_prior,
    }
    with store._conn:
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = 'resolved'", ('{"prior_audit_event_id": null}',),
        )
    assert store.query_recent()[0]["metadata"] == {"prior_audit_event_id": None}
    with store._conn:
        store._conn.execute(
            "UPDATE audit_reference SET prior_audit_event_id = ? WHERE event_id = 'resolved'", ("bad-format",),
        )
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = 'resolved'",
            ('{"prior_audit_event_id":"tel13812345678"}',),
        )
    assert store.query_recent()[0]["metadata"] == {"prior_audit_event_id": "tel[已脱敏]"}


def test_ack_history_does_not_substitute_a_conflicting_reference(store) -> None:
    original = _entry("evt_a13812345678", human_review_required=True)
    assert store.append_event(original)
    assert store.acknowledge_review(original.event_id, "staff_01", 2000) == "acknowledged"
    # 即使两处声称同一事件，事件号与复核记录主键不匹配时只按普通文本处理。
    with store._conn:
        store._conn.execute(
            "UPDATE audit_reference SET reviewed_event_id = ? WHERE event_id = ?",
            ("evt_b13812345678", f"review_ack:{original.event_id}"),
        )
        store._conn.execute(
            "UPDATE audit_log SET metadata = ? WHERE event_id = ?",
            ('{"reviewed_event_id":"evt_b13812345678"}', f"review_ack:{original.event_id}"),
        )
    ack, = store.query_recent(category="review_ack")
    assert ack["metadata"] == {"reviewed_event_id": "evt_b[已脱敏]"}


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


def test_dashboard_retries_after_disconnect(tmp_path: Path, dashboard_api) -> None:
    from time import monotonic, sleep

    create_app, TestClient = dashboard_api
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


def test_dashboard_retries_after_transient_sqlite_error(tmp_path, dashboard_api, monkeypatch, caplog):
    create_app, TestClient = dashboard_api
    retried = Event()
    with SQLiteAuditLogStore(tmp_path / "audit.db", syncer=lambda _: True) as db:
        db.append_event(_entry("evt-1"))
        original = db.sync_pending
        attempts = []

        def flaky():
            attempts.append(None)
            if len(attempts) == 1:
                raise sqlite3.OperationalError("database temporarily busy")
            if original() == 1:
                retried.set()

        monkeypatch.setattr(db, "sync_pending", flaky)
        with TestClient(create_app(audit_store=db, sync_interval_s=0.01)):
            assert retried.wait(3)
        assert db.pending_count() == 0
        assert "后台审计补传失败" in caplog.text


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


def test_redaction_applies_to_storage_legacy_rows_and_replay(tmp_path: Path) -> None:
    phone, plate, identity = "199-0000-0000", "鄂Ｚ·00000", "00000020000101000X"
    db_path = tmp_path / "audit.db"
    sent = []

    def sender(batch):
        sent.extend(batch)
        return True

    event = _entry(
        "evt-privacy", category="estop", summary=f"请求 {plate} {phone}",
        human_annotation=f"备注 {identity}", snapshot_ref=f"截图/{plate}",
        metadata={"labels": [{phone: [plate, 19900000000]}], "flag": True},
    )
    with SQLiteAuditLogStore(db_path, syncer=sender) as db:
        assert db.append_event(event)
        with sqlite3.connect(db_path) as raw:
            stored = raw.execute(
                "SELECT summary, human_annotation, snapshot_ref, metadata FROM audit_log"
            ).fetchone()
            assert all(secret not in str(stored) for secret in (phone, plate, identity))
            raw.execute(
                "UPDATE audit_log SET summary = ?, human_annotation = ?, metadata = ?",
                (f"旧记录 {plate}", phone, json.dumps({"id": identity})),
            )
        row = db.query_recent(limit=1)[0]
        assert row["summary"] == "旧记录 [已脱敏]"
        assert row["human_annotation"] == "[已脱敏]"
        assert row["metadata"] == {"id": "[已脱敏]"}
        assert db.sync_pending() == 1 and sent == [row]
    replay, = replay_entries([event])
    assert replay["metadata"] == {"labels": [{"[已脱敏]": ["[已脱敏]", "[已脱敏]"]}], "flag": True}
    assert replay["event_id"] == "evt-privacy"


# ---- 看板后端 -------------------------------------------------------------


@pytest.fixture()
def client(tmp_path: Path, dashboard_api):
    create_app, TestClient = dashboard_api
    with SQLiteAuditLogStore(tmp_path / "audit.db") as db:
        app = create_app(
            audit_store=db,
            audit_site_id="wuhan_jiangan_template",
            knowledge_base=load_default_knowledge_base(),
            queue_service=DualSourceQueueService(allowed_windows={"1", "3"}),
        )
        with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as test_client:
            yield test_client


def test_dashboard_page_and_health(client) -> None:
    page = client.get("/")
    assert page.status_code == 200
    assert "复核看板" in page.text
    assert "/ws/live" in page.text, "大屏需要实时通道"

    health = client.get("/api/health").json()
    assert health["status"] == "ok"
    assert health["orchestrator_bound"] is False
    assert health["kb_docs"] >= 15


def test_readonly_mode_rejects_robot_actions(client) -> None:
    resp = client.post("/api/hall/query", json={"query_text": "驾驶证到期了怎么换证"})
    assert resp.status_code == 503
    assert "编排器未装配" in resp.json()["detail"]
    assert client.post("/api/estop", json={}).status_code == 503


def test_manual_queue_and_audit_endpoints(client) -> None:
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


@pytest.mark.parametrize(("limit", "status"), [(0, 422), (1, 200), (500, 200), (501, 422)])
def test_audit_recent_validates_limit(client, limit, status) -> None:
    assert client.get("/api/audit/recent", params={"limit": limit}).status_code == status


def test_snapshot_degrades_gracefully(client) -> None:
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


def test_remote_operator_requires_https_credentials_and_same_origin(dashboard_api, store) -> None:
    from starlette.websockets import WebSocketDisconnect

    create_app, TestClient = dashboard_api
    queue = DualSourceQueueService(allowed_windows={"W01"})
    app = create_app(
        audit_store=store, audit_site_id="wuhan_jiangan_template",
        queue_service=queue, operator_credentials=("staff_01", "demo-test-key"),
    )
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


def test_unconfigured_dashboard_is_local_only(dashboard_api) -> None:
    create_app, TestClient = dashboard_api
    with TestClient(create_app(), base_url="http://dashboard.local") as client:
        assert client.get("/api/health").status_code == 403
    with TestClient(
        create_app(), base_url="http://not-loopback.local", client=("127.0.0.1", 50000)
    ) as client:
        assert client.get("/").status_code == 403
