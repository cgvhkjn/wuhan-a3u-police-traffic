"""#37 联合复验。使用 #42 的可信站点接口、临时 SQLite 及进程内补传。"""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore, replay_entries
from hall_service import DualSourceQueueService
from orchestrator import load_site_config
from tests.fakes.in_memory_ports import FakeAudioPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator
from tests.scenarios.test_audit_identity import (
    EVENT_PHONE,
    EVENT_UUID,
    MASK,
    PHONE,
    RUN_11,
    RUN_18,
    _entry,
    _pending,
    _stages,
)
from tests.scenarios.test_audit_identity import (
    audit as _audit_fixture,
)

# 与原 20 项复用相同的临时数据库和合成标识。
audit = _audit_fixture

# 固定公开字段，不从被测 SQL 的列名反推。HTTP 单独附带复核状态。
PUBLIC_KEYS = {
    "event_id",
    "timestamp_ms",
    "site_id",
    "scene",
    "category",
    "summary",
    "result",
    "trace_id",
    "snapshot_ref",
    "human_review_required",
    "human_annotation",
    "synced",
    "metadata",
    "created_at_ms",
}
ACK_PATH = f"/api/audit/review/{EVENT_PHONE}/ack"
ACK_ID = f"review_ack:{EVENT_PHONE}"
RESOLVE_PATH = "/api/queue/resolve/A123"
OPERATOR = {"operator_id": "staff_02"}


def _client(store, **kwargs):
    if "orchestrator" not in kwargs:
        kwargs.setdefault("audit_site_id", "sim")
    app = create_app(audit_store=store, sync_interval_s=0, **kwargs)
    return TestClient(
        app, base_url="http://localhost", client=("127.0.0.1", 50000), raise_server_exceptions=False
    )


@contextmanager
def _real_pending(store, site, round_id, missing=False):
    config = load_site_config(site)
    queue = DualSourceQueueService(allowed_windows=[w.window_id for w in config.windows])
    audio = FakeAudioPort()
    orch, _ = build_scenario_orchestrator(
        site, port_overrides={"queue": queue, "audio": audio, "audit": store}
    )
    queue.submit_manual_call("A123", config.windows[0].window_id, "staff_01", 1000)
    with _client(store, orchestrator=orch, queue_service=queue) as client:
        # 一种是受理不明但有真实审计，一种是受理后缺审计回执。
        fault = (
            patch.object(store, "append_event", return_value=True)
            if missing
            else patch.object(audio, "play_tts", return_value=(True, ""))
        )
        with (
            patch("hall_service.queue_service.uuid4", return_value=round_id),
            patch("orchestrator.state_machine.uuid", SimpleNamespace(uuid4=lambda: EVENT_UUID)),
            fault,
        ):
            initial = client.post("/api/queue/next")
        assert initial.json()["status"] == "UNCONFIRMED"
        pending = _pending(client)
        assert pending["round_id"] == round_id.hex
        assert pending["audit_event_id"] == (None if missing else EVENT_PHONE)
        assert [e["event_id"] for e in store.query_recent(category="queue_call")] == (
            [] if missing else [EVENT_PHONE]
        )
        yield client, queue, {**OPERATOR, "confirmed": True, "round_id": round_id.hex}


def _resolved(client, queue, payload):
    r = client.post(RESOLVE_PATH, json=payload)
    assert r.status_code == 200 and r.json()["status"] == "RESOLVED", r.text
    assert not queue.pending_retries() and "A123" in queue.recent_calls()
    return r.json()["audit_event_id"]


def _read_in_child(path, site_id):
    """由新解释器调用。无父进程内存或未关闭连接可供恢复。"""
    sent = []
    with SQLiteAuditLogStore(path, syncer=lambda batch: sent.extend(batch) or True) as store:
        with _client(store, audit_site_id=site_id) as client:
            response = client.get("/api/audit/recent")
            assert response.status_code == 200
            http = response.json()["items"]
        read = store.query_recent()
        pending = store.pending_entries()
        assert store.sync_pending() == len(pending) > 0
        assert store.pending_count() == store.sync_pending() == 0
        assert store.pending_entries() == []
        return {"read": read, "pending": pending, "http": http, "sent": sent}


def _cold_rows(path, site=None):
    root = Path(__file__).resolve().parents[2]
    program = (
        "import sys, json\n"
        "from tests.scenarios.check_audit_recovery import _read_in_child\n"
        "print(json.dumps(_read_in_child(sys.argv[1], sys.argv[2])))"
    )
    child = subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            program,
            str(path),
            load_site_config(site).site_id if site else "sim",
        ],
        cwd=root,
        env={**os.environ, "PYTHONPATH": str(root / "src"), "PYTHONUTF8": "1"},
        timeout=30,
        check=False,
        capture_output=True,
        encoding="utf-8",
    )
    assert child.returncode == 0, child.stderr
    stages = json.loads(child.stdout)
    with closing(sqlite3.connect(path)) as db:
        rows = db.execute(
            "SELECT event_id, synced FROM audit_log ORDER BY timestamp_ms, rowid"
        ).fetchall()
    assert rows and all(synced == 1 for _, synced in rows)
    expected = [key for key, _ in rows]
    for name, group in stages.items():
        ids = [r["event_id"] for r in group]
        assert ids == (expected if name == "sent" else expected[::-1]), name
        keys = PUBLIC_KEYS | ({"review_acknowledged"} if name == "http" else set())
        for row in group:
            assert set(row) == keys, (name, set(row) ^ keys)
        stages[name] = {r["event_id"]: r for r in group}
    return stages


def _raw_metadata(path, event_id):
    with closing(sqlite3.connect(path)) as db:
        (raw,) = db.execute(
            "SELECT metadata FROM audit_log WHERE event_id=?", (event_id,)
        ).fetchone()
    return json.loads(raw)


def _inject_metadata(path, event_id, metadata):
    # 仅改 pytest 独占的临时库，模拟历史行或独立隔离回读阶段。
    with closing(sqlite3.connect(path)) as db, db:
        assert (
            db.execute(
                "UPDATE audit_log SET metadata=? WHERE event_id=?", (json.dumps(metadata), event_id)
            ).rowcount
            == 1
        )


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize(
    "round_id,missing",
    [(RUN_18, False), (RUN_11, False), (RUN_18, True)],
    ids=["round18", "round11", "no-receipt"],
)
def test_cold_queue_link(tmp_path, site, round_id, missing):
    path = tmp_path / "queue.db"
    with (
        SQLiteAuditLogStore(path) as store,
        _real_pending(store, site, round_id, missing) as (client, queue, payload),
    ):
        event = _resolved(client, queue, payload)
    raw = _raw_metadata(path, event)
    stages = _cold_rows(path, site)
    values = {"sqlite": raw, **{k: group[event]["metadata"] for k, group in stages.items()}}
    links = {k: (v["round_id"], v["prior_audit_event_id"]) for k, v in values.items()}
    assert links == dict.fromkeys(values, (round_id.hex, None if missing else EVENT_PHONE)), links


@pytest.mark.parametrize("kind", ["review", "resolution"])
def test_cold_read_isolated_from_write_redaction(tmp_path, kind):
    path = tmp_path / "read.db"
    with SQLiteAuditLogStore(path) as store:
        if kind == "review":
            assert store.append_event(_entry("queue_call", {}, EVENT_PHONE))
            with _client(store) as client:
                assert client.post(ACK_PATH, json=OPERATOR).json()["status"] == "acknowledged"
            event, fields = ACK_ID, {"reviewed_event_id": EVENT_PHONE}
        else:
            with _real_pending(store, SITE_1F_RAMP, RUN_18) as (client, queue, payload):
                event = _resolved(client, queue, payload)
            fields = {"round_id": RUN_18.hex, "prior_audit_event_id": EVENT_PHONE}
    raw = _raw_metadata(path, event)
    # 即便写入已经误改，也向原来源行回填准确值，使读取判据独立生效。
    metadata = {**raw, **fields, "note": PHONE, "nested": [{"round_id": RUN_11.hex}]}
    _inject_metadata(path, event, metadata)
    assert _raw_metadata(path, event) == metadata
    stages = _cold_rows(path, None if kind == "review" else SITE_1F_RAMP)
    for group in stages.values():
        meta = group[event]["metadata"]
        assert meta["note"] == MASK and meta["nested"] == [{"round_id": MASK + RUN_11.hex[11:]}]
    actual = {
        name: {k: rows[event]["metadata"][k] for k in fields} for name, rows in stages.items()
    }
    assert actual == dict.fromkeys(stages, fields), actual


@pytest.mark.parametrize("kind", ["queue_resolution", "review_ack"])
@pytest.mark.parametrize("legacy", [False, True], ids=["append", "legacy"])
def test_borrowed_receipt_never_grants_trust(tmp_path, kind, legacy):
    path = tmp_path / "forged.db"
    with (
        SQLiteAuditLogStore(path) as store,
        _real_pending(store, SITE_1F_RAMP, RUN_11) as (client, queue, payload),
    ):
        assert _pending(client)["round_id"] != RUN_18.hex
        (original,) = store.query_recent(category="queue_call")
        if kind == "queue_resolution":
            event = "evt_dddddddddddd"
            fields = {"round_id": RUN_18.hex, "prior_audit_event_id": EVENT_PHONE}
            expected = {
                "round_id": "7b" + MASK + "f0b47b4e530c",
                "prior_audit_event_id": "evt_a" + MASK,
            }
            result = "RESOLVED"
        else:
            event = ACK_ID
            fields = {"reviewed_event_id": EVENT_PHONE}
            expected = {"reviewed_event_id": "evt_a" + MASK}
            result = "ACKNOWLEDGED"
        entry = _entry(kind, fields, event).model_copy(
            update={"site_id": original["site_id"], "result": result, "human_annotation": PHONE}
        )
        assert store.append_event(entry)
        assert _pending(client)["round_id"] == payload["round_id"]
        assert "A123" not in queue.recent_calls()
    assert _raw_metadata(path, event) == expected
    if legacy:
        _inject_metadata(path, event, fields)
        assert _raw_metadata(path, event) == fields
    stages = _cold_rows(path, SITE_1F_RAMP)
    (replay,) = replay_entries([entry])
    for row in [replay, *(group[event] for group in stages.values())]:
        assert row["metadata"] == expected and row["human_annotation"] == MASK
        assert row["summary"] == "tel" + MASK


def _abort_after_insert(store, category):
    with store._conn:
        store._conn.execute(
            f"CREATE TEMP TRIGGER qa_abort AFTER INSERT ON audit_log WHEN NEW.category='{category}' "
            "BEGIN SELECT RAISE(ABORT, 'simulated storage failure'); END"
        )


def test_queue_failure_preserves_retry_and_all_tables(audit):
    store, _, _ = audit
    with _real_pending(store, SITE_1F_RAMP, RUN_18) as (client, queue, payload):
        initial = _pending(client)
        _abort_after_insert(store, "queue_resolution")
        before = list(store._conn.iterdump())
        response = client.post(RESOLVE_PATH, json=payload)
        assert response.status_code == 503
        assert _pending(client) == initial and "A123" not in queue.recent_calls()
        assert list(store._conn.iterdump()) == before
        store._conn.execute("DROP TRIGGER qa_abort")
        _resolved(client, queue, payload)
        assert len(store.query_recent(category="queue_resolution")) == 1


@pytest.mark.parametrize("fault", ["collision", "write"])
def test_review_failure_is_atomic_and_retryable(audit, fault):
    store, path, _ = audit
    assert store.append_event(_entry("queue_call", {}, EVENT_PHONE))
    with _client(store) as client:
        if fault == "collision":
            prior = _entry("review_ack", {"reviewed_event_id": EVENT_PHONE}, ACK_ID)
            assert store.append_event(
                prior.model_copy(
                    update={
                        "site_id": "other",
                        "result": "PRIOR",
                        "human_review_required": False,
                    }
                )
            )
        else:
            _abort_after_insert(store, "review_ack")
        before = list(store._conn.iterdump())
        response = client.post(ACK_PATH, json=OPERATOR)
        pending = store.query_recent(only_review=True)
        result = (
            response.status_code,
            store.stats()["human_review"],
            [row["event_id"] for row in pending],
            list(store._conn.iterdump()) == before,
        )
        assert result == (409 if fault == "collision" else 503, 1, [EVENT_PHONE], True), result
        with store._conn:
            if fault == "collision":
                store._conn.execute(
                    "DELETE FROM audit_log WHERE event_id=? AND result='PRIOR'", (ACK_ID,)
                )
            else:
                store._conn.execute("DROP TRIGGER qa_abort")
        for expected in ("acknowledged", "already_acknowledged"):
            assert client.post(ACK_PATH, json=OPERATOR).json()["status"] == expected
        assert store.stats()["human_review"] == 0
        assert len(store.query_recent(category="review_ack")) == 1
    assert _raw_metadata(path, ACK_ID)["reviewed_event_id"] == EVENT_PHONE
    stages = _stages(audit, ACK_ID)
    assert all(r["metadata"]["reviewed_event_id"] == EVENT_PHONE for r in stages.values())


def test_cold_review_keeps_verified_id(tmp_path):
    path = tmp_path / "review.db"
    with SQLiteAuditLogStore(path) as store:
        assert store.append_event(_entry("queue_call", {}, EVENT_PHONE))
        with _client(store) as client:
            assert client.post(ACK_PATH, json=OPERATOR).json()["status"] == "acknowledged"
    raw = _raw_metadata(path, ACK_ID)
    stages = _cold_rows(path)
    assert stages["http"][EVENT_PHONE]["review_acknowledged"] is True
    values = {"sqlite": raw, **{k: rows[ACK_ID]["metadata"] for k, rows in stages.items()}}
    assert all(v["reviewed_event_id"] == EVENT_PHONE for v in values.values()), values


def _create_ack(path):
    with SQLiteAuditLogStore(path) as store:
        assert store.append_event(_entry("queue_call", {}, EVENT_PHONE))
        with _client(store) as client:
            assert client.post(ACK_PATH, json=OPERATOR).json()["status"] == "acknowledged"


def _retry_ack_unchanged(path):
    with SQLiteAuditLogStore(path) as store, _client(store) as client:
        before = list(store._conn.iterdump())
        response = client.post(ACK_PATH, json=OPERATOR)
        assert list(store._conn.iterdump()) == before
        return response.status_code


def test_conflicting_review_metadata_cannot_confirm_duplicate(tmp_path):
    """同一确认行的正文与原事项不一致时，不能凭同名主键认作幂等成功。"""
    path = tmp_path / "conflict.db"
    _create_ack(path)
    _inject_metadata(path, ACK_ID, {"reviewed_event_id": "evt_b" + PHONE})
    assert _retry_ack_unchanged(path) == 409


@pytest.mark.parametrize(
    "raw", ["{}", "{not_valid_json", '["not_a_dict"]'], ids=["empty", "broken", "list"]
)
def test_invalid_ack_metadata_cannot_confirm_duplicate(tmp_path, raw):
    path = tmp_path / "invalid.db"
    _create_ack(path)
    with closing(sqlite3.connect(path)) as db, db:
        changed = db.execute("UPDATE audit_log SET metadata=? WHERE event_id=?", (raw, ACK_ID))
        assert changed.rowcount == 1
    status = _retry_ack_unchanged(path)
    stages = _cold_rows(path)
    values = {name: rows[ACK_ID]["metadata"] for name, rows in stages.items()}
    assert status == 409, (status, values)
    for name, metadata in values.items():
        # 数组可以安全降级为空对象或保留原数组，均不得凭旁证补出引用。
        assert metadata == {} or (isinstance(metadata, list) and json.dumps(metadata) == raw), name


def test_nonstandard_review_id_is_idempotent(audit):
    """正常写入和两次 HTTP 确认，不注入 SQL 故障，不放宽非系统编号的脱敏。"""
    store, path, _ = audit
    original = "manual_" + PHONE
    assert store.append_event(_entry("queue_call", {}, original))
    url = f"/api/audit/review/{original}/ack"
    with _client(store) as client:
        first = client.post(url, json=OPERATOR)
        assert (first.status_code, first.json()["status"]) == (200, "acknowledged")
        before = list(store._conn.iterdump())
        retry = client.post(url, json=OPERATOR)
        assert list(store._conn.iterdump()) == before
        stored = _raw_metadata(path, f"review_ack:{original}")
        assert stored["reviewed_event_id"] == "manual_" + MASK
        assert retry.status_code == 200, retry.text
        assert retry.json()["status"] == "already_acknowledged"


def test_unknown_storage_column_is_not_public(audit):
    """主键不含探针号码，独立检查扩展列名和序列化后任意位置的明文。"""
    store, _, sent = audit
    assert store.append_event(_entry("queue_call", {}))
    probes = {
        "internal_probe": PHONE,
        "internal_id_card": "11010119900101123X",
        "internal_plate": "鄂A·12345",
    }
    with store._conn:
        for column, value in probes.items():
            store._conn.execute(f"ALTER TABLE audit_log ADD COLUMN {column} TEXT")
            assert store._conn.execute(f"UPDATE audit_log SET {column}=?", (value,)).rowcount == 1
    with _client(store) as client:
        (http,) = client.get("/api/audit/recent").json()["items"]
    (read,) = store.query_recent()
    (pending,) = store.pending_entries()
    assert store.sync_pending() == len(sent) == 1
    stages = {"read": read, "pending": pending, "http": http, "sent": sent[0]}
    differences = {
        name: set(row) ^ (PUBLIC_KEYS | ({"review_acknowledged"} if name == "http" else set()))
        for name, row in stages.items()
    }
    leaks = {}
    for name, row in stages.items():
        payload = json.dumps(row, ensure_ascii=False)
        leaks[name] = [key for key, value in probes.items() if value in payload]
    assert not any(leaks.values()) and not any(differences.values()), (leaks, differences)


@pytest.mark.parametrize(
    "field,corrupt,masked",
    [
        ("round_id", RUN_11.hex, MASK + RUN_11.hex[11:]),
        ("prior_audit_event_id", "evt_b" + PHONE, "evt_b" + MASK),
    ],
)
def test_conflicting_queue_reference_has_no_silent_exemption(tmp_path, field, corrupt, masked):
    """独立来源与正文冲突时，不可静默当作两边一致的可信关联。"""
    path = tmp_path / "conflicting-queue.db"
    with (
        SQLiteAuditLogStore(path) as store,
        _real_pending(store, SITE_8F_HALL, RUN_18) as (client, queue, payload),
    ):
        event = _resolved(client, queue, payload)
    raw = _raw_metadata(path, event)
    assert raw[field] != corrupt
    _inject_metadata(path, event, {**raw, field: corrupt})
    assert _raw_metadata(path, event)[field] == corrupt
    stages = _cold_rows(path, SITE_8F_HALL)
    actual = {name: rows[event]["metadata"].get(field) for name, rows in stages.items()}
    assert all(v == masked for v in actual.values()), actual


@pytest.mark.parametrize(
    "missing,reference_round,reference_prior,expected_round,expected_prior",
    [
        (False, RUN_11.hex, "evt_b" + PHONE, "7b" + MASK + "f0b47b4e530c", "evt_a" + MASK),
        (True, RUN_18.hex, "evt_b" + PHONE, RUN_18.hex, None),
        (False, RUN_18.hex, "corrupt_prior", RUN_18.hex, "evt_a" + MASK),
    ],
    ids=["forged-pair", "phantom-prior", "invalid-prior"],
)
def test_conflicting_queue_receipt(
    tmp_path, missing, reference_round, reference_prior, expected_round, expected_prior
):
    """仅改受信表。按字段核对，冲突时保留脱敏正文，合法空值仍须有键。"""
    path = tmp_path / "receipt.db"
    with (
        SQLiteAuditLogStore(path) as store,
        _real_pending(store, SITE_8F_HALL, RUN_18, missing) as (client, queue, payload),
    ):
        event = _resolved(client, queue, payload)
    raw = _raw_metadata(path, event)
    prior = None if missing else EVENT_PHONE
    assert (raw["round_id"], raw["prior_audit_event_id"]) == (RUN_18.hex, prior)
    with closing(sqlite3.connect(path)) as db, db:
        changed = db.execute(
            "UPDATE audit_reference SET round_id=?, prior_audit_event_id=? "
            "WHERE event_id=? AND round_id=? AND prior_audit_event_id IS ?",
            (reference_round, reference_prior, event, RUN_18.hex, prior),
        )
        assert changed.rowcount == 1
    assert _raw_metadata(path, event) == raw
    values = {
        name: rows[event]["metadata"] for name, rows in _cold_rows(path, SITE_8F_HALL).items()
    }
    actual = {name: (m["round_id"], m["prior_audit_event_id"]) for name, m in values.items()}
    assert actual == dict.fromkeys(values, (expected_round, expected_prior)), actual


def test_conflicting_review_receipt(tmp_path):
    path = tmp_path / "review-receipt.db"
    _create_ack(path)
    raw = _raw_metadata(path, ACK_ID)
    assert raw["reviewed_event_id"] == EVENT_PHONE
    with closing(sqlite3.connect(path)) as db, db:
        changed = db.execute(
            "UPDATE audit_reference SET reviewed_event_id=? "
            "WHERE event_id=? AND reviewed_event_id=?",
            ("evt_b" + PHONE, ACK_ID, EVENT_PHONE),
        )
        assert changed.rowcount == 1
    assert _raw_metadata(path, ACK_ID) == raw
    status = _retry_ack_unchanged(path)
    stages = _cold_rows(path)
    actual = {name: rows[ACK_ID]["metadata"]["reviewed_event_id"] for name, rows in stages.items()}
    assert status == 409, (status, actual)
    assert actual == dict.fromkeys(stages, "evt_a" + MASK), actual


@pytest.mark.parametrize("site_id", ["", "other"])
def test_standalone_dashboard_rejects_unbound_or_foreign_site(audit, site_id):
    store, _, _ = audit
    assert store.append_event(_entry("queue_call", {}, EVENT_PHONE))
    before = list(store._conn.iterdump())
    with _client(store, audit_site_id=site_id) as client:
        response = client.get("/api/audit/recent")
        assert response.status_code == 200 and response.json()["items"] == []
        assert client.post(ACK_PATH, json=OPERATOR).status_code == 404
    assert list(store._conn.iterdump()) == before
