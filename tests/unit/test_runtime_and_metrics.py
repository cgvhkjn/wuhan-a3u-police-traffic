"""运行态指标统计、插件式契约装配与 CLI 配置校验测试。"""

from pathlib import Path

import pytest

from contracts import LampPhase, SceneMode, SignalLampState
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


def test_cli_validate_config_pass_and_reject_bad_config(tmp_path: Path):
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

    # 进场严格模式必须拦截“待确认”占位审批词，正式审批值则放行
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--actions",
                str(REPO_ROOT / "configs" / "approved_actions.yaml"),
                "--strict-production",
            ]
        )
        == 1
    )
    approved_yaml = tmp_path / "approved_prod.yaml"
    approved_yaml.write_text(
        (REPO_ROOT / "configs" / "approved_actions.yaml")
        .read_text(encoding="utf-8")
        .replace("江岸交警审核待确认", "武汉江岸交警大队徐警官2026-12-14签批"),
        encoding="utf-8",
    )
    assert (
        cli_main(
            [
                "validate-config",
                str(REPO_ROOT / "configs" / "scene_template.yaml"),
                "--actions",
                str(approved_yaml),
                "--strict-production",
            ]
        )
        == 0
    )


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
    assert orch.scene == SceneMode.FAULT

    # 2. 恢复后启动监控；随后模拟安全通道失联，单次巡检须自动 fail-closed 触发 ESTOP
    hds_online[0] = True
    assert orch.confirm_recovery(operator_id="sup_ryy", note="恢复自检", now_ms=10_100) is True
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
