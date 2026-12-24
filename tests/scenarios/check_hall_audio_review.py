"""双站问答录音与人工复核。显式专项，独立于 515 项历史台账。"""

import wave
from contextlib import closing

import pytest
from fastapi.testclient import TestClient

from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore
from hall_service.knowledge_base import ApprovedKnowledgeBase, KnowledgeDoc
from orchestrator import load_site_config
from tests.fakes.in_memory_ports import FakeAudioPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

QUESTION = "驾驶证期满换证材料"
ANSWER = "hall/test_answer.wav"
FALLBACK = "hall/test_fallback.wav"


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1F", "8F"])
@pytest.mark.parametrize("case", ["ready", "missing", "mismatch", "fallback_missing", "muted"])
def test_hall_audio_review(tmp_path, site, case):
    cfg = load_site_config(site)
    assert cfg.mode == "simulation" and cfg.network_mode == "offline_lan"
    doc = KnowledgeDoc(
        doc_id="QA_DOC",
        title=QUESTION,
        question=QUESTION,
        answer="测试答复",
        status="approved",
        approved_by="TEST_ONLY",
        approved_at="2026-01-01",
        site_ids=[cfg.site_id],
        offline_audio_file=ANSWER,
    )
    kb = ApprovedKnowledgeBase([doc], site_id=cfg.site_id)
    path = tmp_path / ANSWER
    path.parent.mkdir()
    with wave.open(str(path), "wb") as out:
        out.setparams((1, 2, 16000, 0, "NONE", ""))
        out.writeframes(bytes(3200))
    if case == "missing":
        path.unlink()  # 仅删除本例刚生成的合成录音。
    checks = []

    def ready(name):
        checks.append(name)
        return name == ANSWER and path.is_file()

    audio = FakeAudioPort()
    audio.media_ready = ready
    db = tmp_path / "review.db"
    with closing(SQLiteAuditLogStore(db)) as store:
        orch, _ = build_scenario_orchestrator(
            site, port_overrides={"audio": audio, "audit": store, "hall_kb": kb}
        )
        orch.config.hall_audio_muted = case == "muted"
        orch.config.hall_doc_audio_map = {
            "QA_DOC": "hall/other.wav" if case == "mismatch" else ANSWER
        }
        orch.config.hall_fallback_audio_file = FALLBACK
        app = create_app(orchestrator=orch, audit_store=store, knowledge_base=kb, sync_interval_s=0)
        with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
            query = "能不能帮我免罚款" if case == "fallback_missing" else QUESTION
            response = client.post("/api/hall/query", json={"query_text": query})
            assert response.status_code == 200, response.text
            body = response.json()

    with closing(SQLiteAuditLogStore(db)) as reopened:
        rows = reopened.query_recent(category="hall_query")
        pending = reopened.query_recent(only_review=True)
    assert len(rows) == 1 and rows[0]["site_id"] == cfg.site_id
    row = rows[0]
    meta = row["metadata"]
    assert not audio.tts_calls
    assert [call[0] for call in audio.media_calls] == ([ANSWER] if case == "ready" else [])
    if case in ("ready", "missing"):
        assert meta["source_verified"] is True and meta["selected_doc_id"] == "QA_DOC"
        assert checks and set(checks) == {ANSWER}
        assert meta["audio_accepted"] is (case == "ready")
    if case == "missing":
        assert row["result"] == "AUDIO_FAIL"
        assert meta["audio_mode"] == "offline_media_unavailable"
    elif case in ("mismatch", "fallback_missing"):
        assert row["result"] == "FALLBACK_HUMAN"
        if case == "mismatch":
            assert meta["source_verified"] is False
        else:
            assert checks and set(checks) == {FALLBACK}
    else:
        assert row["result"] == "ANSWERED"
        if case == "muted":
            assert meta["audio_mode"] == "muted_display_only"
    expected = case in ("missing", "mismatch", "fallback_missing")
    observed = {
        "http_needs": body["needs_human_review"],
        "sqlite": bool(row["human_review_required"]),
        "reopened_review": row["event_id"] in {r["event_id"] for r in pending},
    }
    if hasattr(store, "capture_hall_receipts"):
        # 配套看板必须回传独立复核标志和与持久化事件一致的播报事实。
        assert body["audio_accepted"] is meta["audio_accepted"]
        assert body["audio_mode"] == meta["audio_mode"]
        assert body["audit_event_id"] == row["event_id"]
        assert body["audit_result"] == row["result"]
        observed["http_review"] = body["human_review_required"]
    assert all(v is expected for v in observed.values()), observed
