"""#37：合成关联号保真与隐私对照。真实看板、临时 SQLite、进程内补传。"""

import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from contracts.models import AuditLogEntry, SceneMode
from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore, replay_entries
from hall_service import DualSourceQueueService
from orchestrator import load_site_config
from tests.fakes.in_memory_ports import FakeAudioPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

# 仅使用合成值。长数字串两侧保留非数字边界，保证每次都能触发现有规则。
OLD = UUID("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa")
NORMAL = UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
RUN_18 = UUID("7b827719947446099026f0b47b4e530c")
PHONE = "13812345678"
RUN_11 = UUID(PHONE + "a4fff8fffffffffffffff")
# 事件 ID 只使用前 12 位，截断后数字串必须在右侧结束。
EVENT_UUID = UUID("a" + PHONE + "4fff8fffffffffffffff")
MASK = "[已脱敏]"
EVENT_PHONE = "evt_a" + PHONE


@pytest.fixture
def audit(tmp_path):
    path = tmp_path / "audit.db"
    sent = []

    def collect(batch):
        sent.extend(batch)
        return True

    with SQLiteAuditLogStore(path, syncer=collect) as store:
        yield store, path, sent


def _stages(audit, event_id):
    """独立检查实际入库值，避免读取阶段再次脱敏掩盖落库泄漏。"""
    store, path, sent = audit
    with closing(sqlite3.connect(path)) as conn:
        summary, metadata = conn.execute(
            "SELECT summary, metadata FROM audit_log WHERE event_id = ?", (event_id,)
        ).fetchone()
    pending = store.pending_entries()
    assert pending
    assert store.sync_pending() == len(pending)
    assert store.pending_count() == 0
    assert store.sync_pending() == 0 and len(sent) == len(pending)
    stages = {"sqlite": {"summary": summary, "metadata": json.loads(metadata)}}
    for name, rows in [("read", store.query_recent()), ("pending", pending), ("sent", sent)]:
        (row,) = [item for item in rows if item["event_id"] == event_id]
        stages[name] = row
    return stages


def _pending(client):
    (current,) = client.get("/api/queue/status").json()["pending_retries"]
    assert current["ticket_no"] == "A123"
    return current


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize(
    "new_round,prior",
    [(NORMAL, NORMAL), (RUN_18, NORMAL), (RUN_11, NORMAL), (NORMAL, EVENT_UUID)],
    ids=["normal", "round-18", "round-11", "prior-11"],
)
def test_resolution_preserves_system_links(audit, monkeypatch, site, new_round, prior):
    store, _, _ = audit
    config = load_site_config(site)
    queue = DualSourceQueueService(allowed_windows=[w.window_id for w in config.windows])
    audio = FakeAudioPort()
    orch, _ = build_scenario_orchestrator(
        site, port_overrides={"queue": queue, "audio": audio, "audit": store}
    )

    def unconfirmed(text, trace_id):
        audio.tts_calls.append((text, trace_id))
        return True, ""

    monkeypatch.setattr(audio, "play_tts", unconfirmed)
    queue.submit_manual_call("A123", config.windows[0].window_id, "staff_01", 1000)
    app = create_app(orchestrator=orch, audit_store=store, queue_service=queue, sync_interval_s=0)
    retry = "/api/queue/retry/A123"
    resolve = "/api/queue/resolve/A123"
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        # 仅替换生成模块的局部绑定，避免影响看板、SQLite 探针或其他线程的 uuid4。
        with monkeypatch.context() as fixed:
            fixed.setattr("hall_service.queue_service.uuid4", lambda: OLD)
            fixed.setattr("orchestrator.state_machine.uuid", SimpleNamespace(uuid4=lambda: OLD))
            initial = client.post("/api/queue/next").json()
            assert initial["status"] == "UNCONFIRMED"
            assert _pending(client)["round_id"] == OLD.hex
            fixed.setattr("hall_service.queue_service.uuid4", lambda: new_round)
            fixed.setattr("orchestrator.state_machine.uuid", SimpleNamespace(uuid4=lambda: prior))
            retried = client.post(retry, json={"confirmed": True, "round_id": OLD.hex}).json()
        assert retried["status"] == "UNCONFIRMED"
        current = _pending(client)
        assert current["round_id"] == new_round.hex
        assert current["audit_event_id"] == retried["audit_event_id"] == "evt_" + prior.hex[:12]
        assert current["audit_event_id"] != initial["audit_event_id"]

        confirmation = {"confirmed": True, "operator_id": "staff_02"}
        for path in (retry, resolve):
            stale = client.post(path, json={**confirmation, "round_id": OLD.hex})
            assert stale.status_code == 409
            assert client.post(path, json=confirmation).status_code == 409
        assert _pending(client) == current
        assert len(audio.tts_calls) == len(store.query_recent()) == 2
        result = client.post(resolve, json={**confirmation, "round_id": new_round.hex})
        assert result.status_code == 200 and result.json()["status"] == "RESOLVED"
        repeated = client.post(resolve, json={**confirmation, "round_id": new_round.hex})
        assert repeated.status_code in (404, 409)
        event_id = result.json()["audit_event_id"]
        rows = client.get("/api/audit/recent").json()["items"]
        (resolution,) = [e for e in rows if e["category"] == "queue_resolution"]
        assert resolution["event_id"] == event_id
        assert len(rows) == 3 and not queue.pending_retries() and len(audio.tts_calls) == 2

    stages = _stages(audit, event_id)
    stages["http"] = resolution
    actual = {
        name: (row["metadata"]["round_id"], row["metadata"]["prior_audit_event_id"])
        for name, row in stages.items()
    }
    expected = (current["round_id"], current["audit_event_id"])
    assert actual == dict.fromkeys(stages, expected), actual


def _entry(category, metadata, event_id="evt_cccccccccccc"):
    return AuditLogEntry(
        event_id=event_id,
        timestamp_ms=1000,
        site_id="sim",
        scene=SceneMode.HALL_SERVICE,
        category=category,
        result="PENDING",
        human_review_required=True,
        summary="tel" + PHONE,
        metadata=metadata,
    )


@pytest.mark.parametrize("original", ["evt_dddddddddddd", EVENT_PHONE], ids=["normal", "review-11"])
def test_review_ack_preserves_verified_event(audit, original):
    store, _, _ = audit
    assert store.append_event(_entry("queue_call", {}, original))
    assert store.acknowledge_review("evt_eeeeeeeeeeee", "staff_02", 1001) == "not_found"
    assert store.acknowledge_review(original, "staff_02", 1002) == "acknowledged"
    assert store.acknowledge_review(original, "staff_02", 1003) == "already_acknowledged"
    (ack,) = store.query_recent(category="review_ack")
    stages = _stages(audit, ack["event_id"])
    actual = {k: row["metadata"]["reviewed_event_id"] for k, row in stages.items()}
    assert actual == dict.fromkeys(stages, original), actual


@pytest.mark.parametrize(
    "category,metadata,expected",
    [
        ("queue_call", {"round_id": RUN_18.hex}, {"round_id": "7b" + MASK + "f0b47b4e530c"}),
        ("queue_resolution", {"round_id": RUN_11.hex}, {"round_id": MASK + RUN_11.hex[11:]}),
        (
            "queue_resolution",
            {"prior_audit_event_id": EVENT_PHONE},
            {"prior_audit_event_id": "evt_a" + MASK},
        ),
        ("review_ack", {"reviewed_event_id": EVENT_PHONE}, {"reviewed_event_id": "evt_a" + MASK}),
        # 类别、字段、格式均吻合，但没有经过真实队列结案，也没有可关联的原事件。
        (
            "queue_resolution",
            {"round_id": RUN_18.hex, "prior_audit_event_id": EVENT_PHONE},
            {"round_id": "7b" + MASK + "f0b47b4e530c", "prior_audit_event_id": "evt_a" + MASK},
        ),
        ("queue_resolution", {"round_id": "round-" + PHONE}, {"round_id": "round-" + MASK}),
        ("queue_resolution", {"round_id": "827719947446099026"}, {"round_id": MASK}),
        (
            "queue_resolution",
            {"nested": {"round_id": RUN_18.hex}},
            {"nested": {"round_id": "7b" + MASK + "f0b47b4e530c"}},
        ),
        (
            "review_ack",
            {"items": [{"reviewed_event_id": EVENT_PHONE}]},
            {"items": [{"reviewed_event_id": "evt_a" + MASK}]},
        ),
        (
            "queue_resolution",
            {"note": "id_827719947446099026", "raw": RUN_18.hex},
            {"note": "id_" + MASK, "raw": "7b" + MASK + "f0b47b4e530c"},
        ),
    ],
    ids=[
        "wrong-category",
        "forged-round",
        "forged-prior",
        "forged-review",
        "forged-pair",
        "bad-format",
        "digits-only",
        "nested-dict",
        "nested-list",
        "free-text",
    ],
)
def test_untrusted_metadata_stays_redacted(audit, category, metadata, expected):
    # 这些记录没有来自队列的有效轮次或复核来源，不能凭字段名、外形或层级豁免。
    store, _, _ = audit
    entry = _entry(category, metadata)
    assert store.append_event(entry)
    stages = _stages(audit, entry.event_id)
    (stages["replay"],) = replay_entries([entry])
    for name, row in stages.items():
        assert row["metadata"] == expected, name
        assert row["summary"] == "tel" + MASK, name
