"""队长核心编排主流程测试（基础必选、动作语音同步、大厅问答/叫号、视觉去重、离线配时研判）。"""

from pathlib import Path

import pytest

from contracts import (
    AuthorizedCommand,
    EventType,
    HallQueryRequest,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
    VisionEvent,
)
from orchestrator import (
    ComplianceViolationError,
    MissionOrchestrator,
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeAuditLogPort,
    FakeHallKnowledgePort,
    FakeMotionPort,
    FakeNavPort,
    FakePerceptionPort,
    FakeQueueCallPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
    FakeTimingAdvisorPort,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _build_orchestrator(network_mode: str = "offline_lan", prefer_offline_audio: bool = True):
    cfg = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml").model_copy(
        update={"network_mode": network_mode, "prefer_offline_audio": prefer_offline_audio}
    )
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    plans = load_offline_timing_plans(REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml")
    ports = {
        "motion": FakeMotionPort(),
        "audio": FakeAudioPort(),
        "nav": FakeNavPort(),
        "safety": FakeSafetyPort(),
        "signal": FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=10_000)),
        "audit": FakeAuditLogPort(),
        "hall_kb": FakeHallKnowledgePort(),
        "queue": FakeQueueCallPort(),
        "perception": FakePerceptionPort(),
        "timing": FakeTimingAdvisorPort(),
    }
    orch = MissionOrchestrator(
        config=cfg,
        approved_actions=actions,
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        nav_port=ports["nav"],
        safety_port=ports["safety"],
        signal_port=ports["signal"],
        audit_port=ports["audit"],
        hall_kb_port=ports["hall_kb"],
        queue_port=ports["queue"],
        perception_port=ports["perception"],
        timing_advisor_port=ports["timing"],
        offline_timing_plans=plans,
    )
    return orch, ports


def test_self_check_and_20_rounds_offline_sync_execution():
    orch, ports = _build_orchestrator(network_mode="offline_lan", prefer_offline_audio=True)
    report = orch.run_self_check(now_ms=10_000, operator_id="op_ryy")
    assert report.passed is True
    assert orch.scene == SceneMode.IDLE

    skews = []
    for i in range(20):
        now = 10_000 + i * 500
        phase = LampPhase.RED if i % 2 == 0 else LampPhase.GREEN
        ports["signal"].lamp = SignalLampState(phase=phase, timestamp_ms=now - 200)
        cmd = AuthorizedCommand(
            command_id=f"cmd_{i}",
            operator_id="op_ryy",
            target_phase=phase,
            issued_at_ms=now,
        )
        decision = orch.handle_traffic_publicity_step(now_ms=now, command=cmd)
        assert decision.executed is True
        assert decision.receipt is not None
        assert decision.receipt.audio_mode == "offline_media"
        assert decision.receipt.trace_id.endswith("_pcm01")
        skews.append(decision.receipt.start_skew_ms)

    assert len(ports["motion"].played) == 20
    assert len(ports["audio"].media_calls) == 20
    assert len(ports["audio"].tts_calls) == 0
    assert max(skews) <= 500.0

    # 手动随时停止 5 次
    for j in range(5):
        orch.stop_current_execution(operator_id="op_ryy", now_ms=30_000 + j * 100)
        assert orch.scene == SceneMode.PAUSED
        assert orch.executor.active_trace_id is None
    assert len(ports["motion"].resets) == 5


def test_online_tts_falls_back_to_offline_media_on_failure():
    orch, ports = _build_orchestrator(network_mode="online_lan", prefer_offline_audio=False)
    ports["audio"].tts_available = False
    decision = orch.handle_traffic_publicity_step(now_ms=10_500)
    assert decision.executed is True
    assert decision.receipt is not None
    assert decision.receipt.audio_mode == "offline_media"
    assert len(ports["audio"].tts_calls) == 1
    assert len(ports["audio"].media_calls) == 1


def test_hall_query_approved_and_out_of_scope_fallback():
    orch, ports = _build_orchestrator()

    ok_res = orch.handle_hall_query(
        HallQueryRequest(query_text="驾驶证期满换证需要什么材料？", timestamp_ms=11_000)
    )
    assert ok_res.needs_human_review is False
    assert "身份证" in ok_res.answer_text

    fallback_res = orch.handle_hall_query(
        HallQueryRequest(query_text="请直接帮我审批通过违章申诉", timestamp_ms=12_000)
    )
    assert fallback_res.needs_human_review is True
    assert "人工审核" in fallback_res.answer_text
    assert ports["audit"].order[-1].human_review_required is True


def test_dual_source_queue_call_and_human_annotation():
    orch, ports = _build_orchestrator()
    # 1) 授权接口叫号
    ports["queue"].queue.append(
        QueueCallRecord(ticket_no="A001", window_id="W01", source=QueueSource.API, timestamp_ms=13_000)
    )
    rec1 = orch.handle_queue_call(now_ms=13_100)
    assert rec1 is not None and rec1.ticket_no == "A001"
    assert "授权测试叫号" in ports["audit"].order[-1].human_annotation

    # 2) 工作人员后台录入叫号兜底
    manual = ports["queue"].submit_manual_call("A002", "W02", "staff_01", 13_500)
    rec2 = orch.handle_queue_call(now_ms=13_600, manual_call=manual)
    assert rec2 is not None and rec2.source == QueueSource.MANUAL
    assert "staff_01" in ports["audit"].order[-1].human_annotation


def test_vision_event_dedup_and_anonymous_redline():
    orch, ports = _build_orchestrator()
    ev1 = VisionEvent(
        event_type=EventType.NO_HELMET,
        zone_id="t_junction_north",
        track_id="anon_trk_42",
        confidence=0.93,
        timestamp_ms=20_000,
        snapshot_ref="snap_001.jpg",
    )
    ev2_dup = ev1.model_copy(update={"timestamp_ms": 23_000})  # 3s 内重复，应被 10s 去重窗合并
    ports["perception"].events = [ev1, ev2_dup]

    accepted = orch.handle_vision_events(now_ms=23_000)
    assert len(accepted) == 1
    assert ports["audit"].order[-1].human_review_required is True

    # 伪装成车牌号（含小写）、下划线身份证号或快照名含身份证号均必须被合规守卫拦截
    for bad_ev in (
        ev1.model_copy(update={"track_id": "鄂A88888", "timestamp_ms": 40_000}),
        ev1.model_copy(update={"track_id": "鄂a88888", "timestamp_ms": 41_000}),
        ev1.model_copy(update={"track_id": "id_110101199001011234", "timestamp_ms": 42_000}),
        ev1.model_copy(update={"snapshot_ref": "snap_110101199001011234.jpg", "timestamp_ms": 43_000}),
    ):
        ports["perception"].events = [bad_ev]
        with pytest.raises(ComplianceViolationError):
            orch.handle_vision_events(now_ms=bad_ev.timestamp_ms)


def test_offline_traffic_timing_recommendation_wh_p1():
    orch, ports = _build_orchestrator()
    snapshot = ports["perception"].snapshot
    snapshot.timestamp_ms = 49_500
    assert not snapshot.source_site_id
    missing = orch.handle_traffic_timing_step("jiangan_sim_t_junction_01", "08:00-09:00", 49_500)
    assert missing.recommended_plan_id == "NO_VALID_DATA"
    rejected = ports["audit"].order[-1]
    assert rejected.result == "SNAPSHOT_SOURCE_MISSING" and rejected.human_review_required

    snapshot.source_site_id = "wuhan_jiangan_template"
    snapshot.timestamp_ms = 50_000
    rec = orch.handle_traffic_timing_step(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="08:00-09:00",
        now_ms=50_000,
    )
    assert rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    assert rec.simulation_only is True
    assert orch.scene == SceneMode.TRAFFIC_TIMING
    assert ports["audit"].order[-1].result == "SIMULATION_ONLY"
