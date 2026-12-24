"""运行态指标统计、插件式契约装配与 CLI 配置校验测试。"""

import json
from pathlib import Path

import pytest
import yaml

from contracts import ControlOwner, EmergencyState, LampPhase, SceneMode, SignalLampState
from orchestrator import (
    OrchestratorSupervisor,
    WorkenMetricsTracker,
    build_orchestrator_from_files,
    verify_port_bindings,
)
from orchestrator.cli import main as cli_main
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


def test_metrics_tracker_p95_and_worken_accumulation():
    tracker = WorkenMetricsTracker()
    for i in range(1, 21):
        tracker.record_execution(success=True, duration_ms=5000, skew_ms=float(i * 10))
    tracker.record_execution(success=False, duration_ms=5000, skew_ms=999.0)
    tracker.record_fault()
    tracker.record_estop()
    tracker.record_manual_takeover()

    snap = tracker.snapshot()
    assert snap.total_executions == 21
    assert snap.successful_executions == 20
    assert snap.worken_active_ms == 100_000
    assert snap.sync_skew_samples == 21
    # 21个样本 95% 分位为第 20 个有序样本（200.0ms）
    assert snap.sync_skew_p95_ms == 200.0
    assert snap.fault_count == 1
    assert snap.estop_count == 1
    assert snap.manual_takeover_count == 1


def test_runtime_factory_verifies_port_contracts_and_snapshot():
    # 缺少必选端口或传入不合契约对象应明确报错
    with pytest.raises(TypeError, match="模块契约校验失败"):
        build_orchestrator_from_files(
            REPO_ROOT / "configs" / "scene_template.yaml",
            REPO_ROOT / "configs" / "approved_actions.yaml",
            motion_port=object(),
        )

    statuses = verify_port_bindings(
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=FakeSafetyPort(),
        signal_port=FakeSignalSourcePort(),
        audit_port=FakeAuditLogPort(),
        hall_kb_port=FakeHallKnowledgePort(),
        queue_port=FakeQueueCallPort(),
        perception_port=FakePerceptionPort(),
        timing_advisor_port=FakeTimingAdvisorPort(),
    )
    assert all(s.bound and s.compliant for s in statuses)

    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=FakeSafetyPort(),
        signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=1000)),
        audit_port=FakeAuditLogPort(),
        hall_kb_port=FakeHallKnowledgePort(),
        queue_port=FakeQueueCallPort(),
        perception_port=FakePerceptionPort(),
        timing_advisor_port=FakeTimingAdvisorPort(),
    )
    dec = orch.handle_traffic_publicity_step(now_ms=1200)
    assert dec.executed is True
    snap = orch.get_runtime_snapshot()
    assert snap["scene"] == "TRAFFIC_PUBLICITY"
    assert snap["metrics"]["successful_executions"] == 1
    assert snap["metrics"]["worken_active_ms"] == 6000


def test_cli_validate_config_pass_and_reject_bad_config(tmp_path: Path, capsys):
    rc_ok = cli_main(
        [
            "validate-config",
            str(REPO_ROOT / "configs" / "scene_template.yaml"),
            "--actions",
            str(REPO_ROOT / "configs" / "approved_actions.yaml"),
            "--timing-plans",
            str(REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"),
        ]
    )
    assert rc_ok == 0

    bad_cfg = tmp_path / "bad_site.yaml"
    bad_cfg.write_text(
        "site:\n  site_id: bad\n  site_name: bad\ncompliance:\n  allow_real_traffic_command: true\n",
        encoding="utf-8",
    )
    assert cli_main(["validate-config", str(bad_cfg)]) == 1

    # 严格模式只用临时合成数据，不能凭仓库或工作目录中的正式库误通过。
    config_dir = REPO_ROOT / "configs"
    actions = config_dir / "approved_actions.yaml"
    approved = tmp_path / "actions_test_only.yaml"
    approved.write_text(
        actions.read_text(encoding="utf-8").replace("江岸交警审核待确认", "TEST_ONLY_QA"),
        encoding="utf-8",
    )
    site = tmp_path / "site_test_only.yaml"
    kb = tmp_path / "kb_test_only.yaml"
    cfg = yaml.safe_load((config_dir / "scene_template.yaml").read_text(encoding="utf-8"))
    cfg["hall_service"]["knowledge_base_path"] = kb.as_posix()
    site.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")

    def validate(action_path):
        return cli_main([
            "validate-config", str(site), "--actions", str(action_path), "--strict-production"
        ])

    capsys.readouterr()
    assert validate(approved) == 1
    assert "知识库文件不存在" in capsys.readouterr().err
    doc = {
        "doc_id": "TEST_ONLY", "title": "测试", "question": "测试问题", "answer": "测试回答",
        "status": "approved", "approved_by": "TEST_ONLY_QA", "approved_at": "2020-01-01",
        "site_ids": ["other_site"],
    }
    kb.write_text(yaml.safe_dump({"documents": [doc]}), encoding="utf-8")
    assert validate(approved) == 1
    assert "无适用于站点" in capsys.readouterr().err
    doc["site_ids"] = [cfg["site"]["site_id"]]
    kb.write_text(yaml.safe_dump({"documents": [doc]}), encoding="utf-8")
    assert validate(actions) == 1
    assert "待确认占位值" in capsys.readouterr().err
    assert validate(approved) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["approved_kb_docs_count"] == 1
    assert Path(summary["resolved_kb_path"]).resolve() == kb.resolve()


def test_orchestrator_supervisor_enforces_self_check_and_fail_closed_monitoring():
    """P1 #1：非演示监控器自检失败拒绝启动，启动后检测到安全通道失联自动触发急停。"""
    safety = FakeSafetyPort()
    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=safety,
        signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=1000)),
        audit_port=FakeAuditLogPort(),
    )

    # 1. 安全通道离线时强制自检失败且拒绝启动后台监控线程
    hds_online = [False]
    safety.health_check = lambda: hds_online[0]
    sup = OrchestratorSupervisor(orch, operator_id="sup_ryy", now_ms_fn=lambda: 10_000)
    rep_fail = sup.start()
    assert rep_fail.passed is False
    assert sup.is_running is False
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    assert safety.sw_estop_calls >= 1 and safety.emergency.software_emergency_stop
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 1, "sup_ryy", 10_010)
    assert not orch.active_nav_task_ids

    # 2. HDS 恢复在线不代替设备解除急停和人工确认。
    hds_online[0] = True
    assert orch.confirm_recovery("sup_ryy", "仍处于急停", now_ms=10_050) is False
    assert orch.scene == SceneMode.ESTOP and not sup.is_running
    safety.emergency = EmergencyState()
    assert orch.confirm_recovery(operator_id="sup_ryy", note="恢复自检", now_ms=10_100) is True
    assert orch.scene == SceneMode.IDLE
    rep_ok = sup.start()
    assert rep_ok.passed is True
    assert sup.is_running is True
    try:
        assert sup.poll_once(now_ms=16_000) is False
        hds_online[0] = False
        assert sup.poll_once(now_ms=22_000) is True
        assert orch.scene == SceneMode.ESTOP
    finally:
        sup.stop()
        assert sup.is_running is False


def test_offline_speech_port_binding_self_check_and_site_config_loading(tmp_path: Path):
    """离线语音资产端口可选装配、自检联动，以及站点 hall_service 离线语音/静音配置强校验。"""
    import yaml
    from orchestrator.config_loader import load_site_config

    class _FakeOfflineSpeechPort:
        def __init__(self, healthy: bool = True) -> None:
            self.healthy = healthy

        def resolve_hall_answer_audio(self, result) -> str:
            return "hall/default.wav"

        def prepare_queue_call_audio(self, record, window_label: str, direction_hint: str, speech_text: str) -> str:
            return f"queue/{record.ticket_no}.wav"

        def health_check(self) -> bool:
            return self.healthy

    # 1. 可选扩展端口契约校验（不合规对象必须拦截）与自检联动
    with pytest.raises(TypeError, match="offline_speech_port"):
        build_orchestrator_from_files(
            REPO_ROOT / "configs" / "scene_template.yaml",
            REPO_ROOT / "configs" / "approved_actions.yaml",
            REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
            motion_port=FakeMotionPort(),
            audio_port=FakeAudioPort(),
            nav_port=FakeNavPort(),
            safety_port=FakeSafetyPort(),
            signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=1000)),
            audit_port=FakeAuditLogPort(),
            offline_speech_port=object(),
        )

    offline_port = _FakeOfflineSpeechPort(healthy=False)
    orch = build_orchestrator_from_files(
        REPO_ROOT / "configs" / "scene_template.yaml",
        REPO_ROOT / "configs" / "approved_actions.yaml",
        REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=FakeSafetyPort(),
        signal_port=FakeSignalSourcePort(SignalLampState(phase=LampPhase.RED, timestamp_ms=1000)),
        audit_port=FakeAuditLogPort(),
        offline_speech_port=offline_port,
    )
    rep_fail = orch.run_self_check(now_ms=1000, operator_id="op_ryy")
    assert rep_fail.passed is False
    assert rep_fail.checks["offline_speech"] is False

    offline_port.healthy = True
    assert orch.confirm_recovery(operator_id="op_ryy", note="离线语音就绪", now_ms=1100) is True
    rep_ok = orch.run_self_check(now_ms=1200, operator_id="op_ryy")
    assert rep_ok.passed is True
    assert rep_ok.checks["offline_speech"] is True

    # 2. 站点 YAML 新增 hall_service 离线语音配置解析与严格布尔校验
    raw = yaml.safe_load((REPO_ROOT / "configs" / "scene_template.yaml").read_text(encoding="utf-8"))
    raw["hall_service"]["audio_muted"] = True
    raw["hall_service"]["fallback_audio_file"] = "hall/fallback_human.wav"
    raw["hall_service"]["doc_audio_map"] = {"kb_001": "hall/kb_001.wav"}
    good_cfg = tmp_path / "site_good.yaml"
    good_cfg.write_text(yaml.safe_dump(raw, allow_unicode=True), encoding="utf-8")
    loaded = load_site_config(good_cfg)
    assert loaded.hall_audio_muted is True
    assert loaded.hall_fallback_audio_file == "hall/fallback_human.wav"
    assert loaded.hall_doc_audio_map == {"kb_001": "hall/kb_001.wav"}

    raw["hall_service"]["audio_muted"] = "false"
    bad_cfg = tmp_path / "site_bad.yaml"
    bad_cfg.write_text(yaml.safe_dump(raw, allow_unicode=True), encoding="utf-8")
    with pytest.raises(ValueError, match="hall_service.audio_muted"):
        load_site_config(bad_cfg)
