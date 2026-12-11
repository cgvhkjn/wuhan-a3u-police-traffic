"""契约模型、合规红线、AimDK 限流约束与声明式 YAML 配置加载测试。"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from contracts import (
    ApprovedActionUnit,
    AuditLogPort,
    ComplianceConfig,
    EventType,
    HallKnowledgePort,
    PerceptionPort,
    PollingGuardConfig,
    QueueCallPort,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
    TimingRecommendation,
    TrafficTimingAdvisorPort,
    VisionEvent,
)
from orchestrator import (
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


def test_load_default_yaml_configs():
    site = load_site_config(REPO_ROOT / "configs" / "scene_template.yaml")
    actions = load_approved_actions(REPO_ROOT / "configs" / "approved_actions.yaml")
    plans = load_offline_timing_plans(REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml")

    assert site.site_id == "wuhan_jiangan_template"
    assert site.prefer_offline_audio is True
    assert site.aimdk.hdu_ip == "10.42.10.10"
    assert site.aimdk.adu_ip == "10.42.10.11"
    assert site.aimdk.mdu_ip == "10.42.10.12"
    assert site.polling_guard.alert_poll_interval_sec >= 5.0
    assert "traffic_stop_publicity" in actions
    assert "traffic_go_publicity" in actions
    assert len(plans) >= 3
    by_id = {p.plan_id: p for p in plans}
    assert by_id["PLAN_MAIN_PEAK"].trigger_conditions.get("min_main_queue") == 9
    assert by_id["PLAN_PEDESTRIAN_SAFE"].trigger_conditions.get("or_obstruction_detected") is True


@pytest.mark.parametrize(
    "kwargs",
    [
        {"allow_real_traffic_command": True},
        {"allow_identity_recognition": True},
        {"allow_auto_enforcement": True},
        {"allow_real_signal_control": True},
        {"require_human_review": False},
    ],
)
def test_compliance_redlines_reject_violations(kwargs):
    with pytest.raises(ValidationError):
        ComplianceConfig(**kwargs)


def test_aimdk_polling_guard_rejects_high_frequency():
    with pytest.raises(ValidationError):
        PollingGuardConfig(alert_poll_interval_sec=1.0)
    with pytest.raises(ValidationError):
        PollingGuardConfig(audio_poll_interval_sec=0.5)


def test_action_unit_enforces_playtts_1024_bytes_and_offline_file():
    with pytest.raises(ValidationError):
        ApprovedActionUnit(
            action_id="too_long",
            name="超长话术",
            motion_id="/mcap/a.mcap",
            duration_ms=3000,
            tts_text="测" * 400,  # 1200 UTF-8 bytes > 1024
            offline_audio_file="a.pcm",
            approved_by="test",
        )
    with pytest.raises(ValidationError):
        ApprovedActionUnit(
            action_id="no_offline",
            name="缺离线音频",
            motion_id="/mcap/a.mcap",
            duration_ms=3000,
            tts_text="文明出行",
            offline_audio_file="   ",
            approved_by="test",
        )


def test_vision_event_forbids_identity_extra_fields():
    with pytest.raises(ValidationError):
        VisionEvent(
            event_type=EventType.NO_HELMET,
            zone_id="zone_a",
            track_id="trk_01",
            confidence=0.9,
            timestamp_ms=1000,
            plate_number="鄂A12345",  # type: ignore[call-arg]
        )


def test_timing_recommendation_must_be_simulation_only():
    with pytest.raises(ValidationError):
        TimingRecommendation(
            intersection_id="int_1",
            recommended_plan_id="PLAN_1",
            recommended_plan_name="测试",
            rationale="test",
            simulation_only=False,
        )


def test_all_contract_protocols_runtime_checkable():
    assert isinstance(FakeMotionPort(), RobotMotionPort)
    assert isinstance(FakeAudioPort(), RobotAudioPort)
    assert isinstance(FakeNavPort(), RobotNavPort)
    assert isinstance(FakeSafetyPort(), RobotSafetyPort)
    assert isinstance(FakeSignalSourcePort(), SignalSourcePort)
    assert isinstance(FakeAuditLogPort(), AuditLogPort)
    assert isinstance(FakeHallKnowledgePort(), HallKnowledgePort)
    assert isinstance(FakeQueueCallPort(), QueueCallPort)
    assert isinstance(FakePerceptionPort(), PerceptionPort)
    assert isinstance(FakeTimingAdvisorPort(), TrafficTimingAdvisorPort)
