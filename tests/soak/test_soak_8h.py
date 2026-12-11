"""8 小时连续运行压测自动化回归测试（Issue #2｜tests/soak/）。

覆盖验证项：
1. 8 小时混合业务虚拟时钟压测、`availability_ratio` 与 `execution_success_rate` 区分；
2. `--step-sec 5` 与极短步长下 `worken_active_ms` / `worken_active_hours` 不超物理墙钟；
3. `--realtime` 漂移补偿、阻塞超时重锚定（防突发追赶）、checkpoint 原子落盘与中断安全停机；
4. 端口抛错受控计入 `unexpected_failures`、连续故障熔断停机、部分接受（PARTIAL）判定非零退出；
5. 只读信号源不误记不可用周期、单批受限审计存储（模拟 SQLite 200 条上限）多批循环清空；
6. 直连吴鑫 PR #6 `AdapterBundle` + 尹文卓 PR #7 `PerceptionService` / `OfflineTimingAdvisor` 联调。
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

from adapters import build_adapters_from_site_config
from contracts import LampPhase, SignalLampState
from orchestrator import load_approved_actions, load_site_config
from perception import (
    Detection,
    Frame,
    MockDetector,
    OfflineTimingAdvisor,
    PerceptionService,
    load_scene_config,
)
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeMotionPort, FakeSafetyPort
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    ScenarioHallKnowledgePort,
)
from tests.soak.soak_runner import (
    SoakConfig,
    _build_injection_schedule,
    evaluate_soak_acceptance,
    run_soak_test,
)
from tests.soak.soak_runner import main as soak_cli_main


def test_8h_continuous_soak_mixed_workload_and_snapshot_metrics():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=8 * 3600,
            step_interval_sec=10.0,
            snapshot_interval_sec=1800,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
    )

    assert summary.site_id == "wuhan_jiangan_1f_ramp_junction_sim"
    assert summary.run_status == "completed"
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.completed_cycles == summary.total_cycles == 2_880
    assert summary.in_progress_cycle is None
    assert summary.interrupted is False
    assert summary.snapshots_collected == 16
    assert summary.total_executions == summary.total_cycles - 5
    assert summary.execution_success_rate == 1.0
    assert summary.unavailable_cycles == 5
    assert 0.99 <= summary.availability_ratio < 1.0
    assert summary.unexpected_failures == 0
    assert 0 < summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert 4.0 <= summary.worken_active_hours <= 8.0
    assert summary.sync_skew_samples == summary.total_executions
    assert summary.sync_skew_p95_ms <= 500.0
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.human_review_pending_count > 0
    assert summary.pending_audit_logs_end == 0
    assert summary.offline_sync_recovered_total > 0
    assert summary.memory_peak_kib >= summary.memory_start_kib > 0
    assert summary.bound_port_types["motion"] == "FakeMotionPort"
    assert summary.safety_polls_executed <= int(28_800 / 5.0) + 10
    assert evaluate_soak_acceptance(summary) == []


def test_8h_soak_step_5s_and_short_run_never_exceed_wall_clock_worken():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=8 * 3600,
            step_interval_sec=5.0,
            snapshot_interval_sec=3600,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
    )
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert summary.worken_active_hours <= 8.0

    # 极短 5s 窗口验证：小时展示值亦不得因四舍五入越过 5/3600 小时
    short = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=5,
            step_interval_sec=5.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        )
    )
    assert short.worken_active_ms <= short.simulated_elapsed_sec * 1000
    assert short.worken_active_hours <= short.simulated_elapsed_sec / 3600.0


def test_8h_soak_zero_fault_clean_run_on_8f_hall_site():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_8F_HALL,
            duration_sec=8 * 3600,
            step_interval_sec=20.0,
            snapshot_interval_sec=3600,
            realtime=False,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        )
    )

    assert summary.site_id == "wuhan_jiangan_8f_hall_sim"
    assert summary.run_status == "completed"
    assert summary.unavailable_cycles == 0
    assert summary.availability_ratio == 1.0
    assert summary.execution_success_rate == 1.0
    assert summary.pending_audit_logs_end == 0


def test_short_soak_injection_schedule_is_mutually_exclusive_and_ge_one():
    for total in (1, 2, 3, 4, 5, 6, 8, 12):
        faults, takeovers, estops = _build_injection_schedule(
            total,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
        assert all(1 <= c <= total for c in faults | takeovers | estops)
        assert faults.isdisjoint(takeovers)
        assert faults.isdisjoint(estops)
        assert takeovers.isdisjoint(estops)


def test_realtime_drift_overrun_reanchor_and_interrupt_safe_shutdown(tmp_path: Path):
    """验证漂移补偿、超时后重锚定（防无睡眠突发追赶）、中断停机与周期完成记账。"""
    checkpoint_file = tmp_path / "realtime_checkpoint.json"
    fake_mono = [100.0]
    fake_wall = [1_765_400_000.0]
    sleep_calls: list[float] = []
    motion = FakeMotionPort()

    class _SlowSecondMotion(FakeMotionPort):
        def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
            if len(self.played) == 1:
                # 模拟第 2 周期阻塞超时 16s
                fake_mono[0] += 16.0
                fake_wall[0] += 16.0
            return super().play_motion(motion_id, duration_ms, auto_reset)

    motion = _SlowSecondMotion()

    def _sleep(sec: float) -> None:
        sleep_calls.append(round(sec, 3))
        if len(sleep_calls) == 3:
            raise KeyboardInterrupt("模拟真机测试人工中断")
        fake_mono[0] += sec + 0.4
        fake_wall[0] += sec + 0.4

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=60,
            step_interval_sec=10.0,
            snapshot_interval_sec=20,
            realtime=True,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=checkpoint_file,
        ),
        ports={"motion": motion},
        sleep_fn=_sleep,
        monotonic_fn=lambda: fake_mono[0],
        wall_time_fn=lambda: fake_wall[0],
    )

    assert summary.interrupted is True
    assert summary.run_status == "interrupted"
    # 周期 1 睡 10.0s；周期 2 补偿睡 9.6s 并阻塞 16s；周期 3 超时重锚定不睡；周期 4 睡眠时中断
    assert summary.completed_cycles == 3
    assert summary.in_progress_cycle == 4
    assert summary.overrun_cycles == 1
    assert sleep_calls[0] == 10.0
    assert sleep_calls[1] == 9.6
    # 中断时必须已主动触发安全停机（动作复位）
    assert len(motion.resets) >= 1
    assert checkpoint_file.exists()
    assert list(tmp_path.glob("*.tmp")) == []


def test_port_exceptions_batched_audit_readonly_lamp_and_partial_rejection(
    tmp_path: Path,
):
    """验证端口异常计入 unexpected_failures、SQLite 分批补传清空、只读灯源与动作拒绝识别。"""

    class _FlakyKB(ScenarioHallKnowledgePort):
        def query_approved_kb(self, req, threshold):
            raise RuntimeError("模拟知识库临时断连")

    class _BatchedAudit(FakeAuditLogPort):
        """模拟 PR #9 SQLiteAuditLogStore 每次最多补传 5 条的分批行为。"""

        def sync_pending(self) -> int:
            if not self.online:
                return 0
            count = 0
            for entry in self.order:
                if not entry.synced:
                    entry.synced = True
                    count += 1
                    if count >= 5:
                        break
            return count

    class _ReadOnlySignal:
        def get_latest_lamp_state(self) -> SignalLampState:
            return SignalLampState(phase=LampPhase.RED, timestamp_ms=1_000_000_000)

    class _DynamicReadOnlySignal:
        def __init__(self) -> None:
            self.now_ms = 1_000_000

        def get_latest_lamp_state(self) -> SignalLampState:
            self.now_ms += 10_000
            return SignalLampState(phase=LampPhase.RED, timestamp_ms=self.now_ms - 100)

    # 1) KB 异常被捕获记录、分批审计终态清空为 0、只读灯源不误记故障周期
    ckpt = tmp_path / "flaky_ckpt.json"
    s1 = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=130,
            step_interval_sec=10.0,
            snapshot_interval_sec=60,
            inject_planned_faults=True,
            inject_manual_interventions=False,
            checkpoint_path=ckpt,
        ),
        ports={
            "hall_kb": _FlakyKB(),
            "audit": _BatchedAudit(),
            "signal": _DynamicReadOnlySignal(),
        },
    )
    assert s1.completed_cycles == 13
    assert s1.unexpected_failures == 1  # 第 12 周期 KB 抛错被捕获
    assert s1.unsupported_fault_injections == 2  # 只读灯源未误计为故障注入
    assert s1.fault_count == 0
    assert s1.pending_audit_logs_end == 0  # 多批补传彻底清空
    assert ckpt.exists()

    # 2) 未使用超长动作条目不影响实际执行的 6s 宣传动作调度次数
    actions = load_approved_actions(APPROVED_ACTIONS_YAML)
    unused_long = actions["helmet_reminder"].model_copy(
        update={"action_id": "unused_20s", "duration_ms": 20_000}
    )
    cfg_30s = SoakConfig(
        duration_sec=30,
        step_interval_sec=10.0,
        inject_planned_faults=False,
        inject_manual_interventions=False,
    )
    with patch(
        "tests.soak.soak_runner.load_approved_actions",
        return_value={**actions, "unused_20s": unused_long},
    ):
        s_unused = run_soak_test(cfg_30s)
    assert s_unused.total_executions == 3

    # 3) 运动端口拒绝动作（PARTIAL）必须计入非预期失败并使验收失败（非零退出）
    class _RejectMotion(FakeMotionPort):
        def play_motion(self, *args, **kwargs) -> bool:
            return False

    s_reject = run_soak_test(cfg_30s, ports={"motion": _RejectMotion()})
    assert s_reject.execution_success_rate == 0.0
    assert s_reject.unexpected_failures == 3
    assert s_reject.availability_ratio == 0.0
    assert evaluate_soak_acceptance(s_reject) != []

    # 4) 审计补传自身抛错也不得丢失终态报告与 checkpoint
    class _BrokenSyncAudit(FakeAuditLogPort):
        def sync_pending(self) -> int:
            raise RuntimeError("模拟审计远端同步失败")

    broken_ckpt = tmp_path / "broken_sync.json"
    s_broken = run_soak_test(
        SoakConfig(
            duration_sec=20,
            step_interval_sec=10.0,
            snapshot_interval_sec=10,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=broken_ckpt,
        ),
        ports={"audit": _BrokenSyncAudit(), "safety": FakeSafetyPort()},
    )
    assert s_broken.completed_cycles == 2
    assert s_broken.unexpected_failures >= 1
    assert broken_ckpt.exists()


def test_soak_runner_integrates_pr6_adapters_and_pr7_perception_ports():
    """验证压测器同时直连 PR #6 仿真适配层与 PR #7 真实视觉/离线配时模块跑通联调。"""
    site_cfg = load_site_config(SITE_1F_RAMP)
    bundle = build_adapters_from_site_config(site_cfg)
    scene_cfg = load_scene_config(SITE_1F_RAMP)
    detector = MockDetector([Detection("rider", (200, 180, 280, 320), 0.95)])
    perception_svc = PerceptionService(
        scene_cfg, detector=detector, auto_step_on_poll=False
    )
    timing_advisor = OfflineTimingAdvisor()

    def _feed_frames(cycle_no: int, ts_ms: int) -> None:
        perception_svc.process_frame(Frame(timestamp_ms=ts_ms - 33))
        perception_svc.process_frame(Frame(timestamp_ms=ts_ms))

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=300,
            step_interval_sec=10.0,
            snapshot_interval_sec=150,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        ),
        ports={
            **bundle.as_orchestrator_kwargs(),
            "perception": perception_svc,
            "timing": timing_advisor,
        },
        vision_feed_fn=_feed_frames,
    )

    assert summary.run_status == "completed"
    assert summary.completed_cycles == 30
    assert summary.unexpected_failures == 0
    assert summary.bound_port_types["motion"] == "SimMotionAdapter"
    assert summary.bound_port_types["perception"] == "PerceptionService"
    assert summary.bound_port_types["timing"] == "OfflineTimingAdvisor"
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.availability_ratio < 1.0
    assert summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000


def test_soak_cli_entrypoint_writes_valid_json_report(tmp_path: Path):
    out_file = tmp_path / "soak_1h_report.json"
    rc = soak_cli_main(
        [
            "--site",
            str(SITE_1F_RAMP),
            "--hours",
            "1",
            "--step-sec",
            "30",
            "--output",
            str(out_file),
        ]
    )
    assert rc == 0
    assert out_file.exists()
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["run_status"] == "completed"
    assert data["planned_duration_sec"] == 3600
    assert data["availability_ratio"] < 1.0
    assert data["execution_success_rate"] == 1.0
    assert data["worken_active_ms"] <= data["simulated_elapsed_sec"] * 1000
    assert data["sync_skew_p95_ms"] <= 500.0
    assert data["pending_audit_logs_end"] == 0
