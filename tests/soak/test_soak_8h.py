"""8 小时连续运行压测自动化回归测试（Issue #2｜tests/soak/）。

使用虚拟时钟在毫秒~秒级完成完整 8 小时（28,800s）连续业务周期验证，
确保兼容 GitHub Actions CI（避免阻塞超时），同时覆盖：
- 真实 `availability_ratio` 与 `execution_success_rate` 区分；
- `--step-sec 5` 短步长下 `worken_active_ms <= simulated_elapsed_sec * 1000` 物理守恒；
- `--realtime` 漂移补偿睡眠、checkpoint 原子落盘、`KeyboardInterrupt` 优雅兜底；
- 故障/急停/接管短周期注入互斥且全 `>= 1`；
- 外部适配层（吴鑫 PR #6 `build_adapters_from_site_config`）直插联调与 `tracemalloc` 观测。
"""

from __future__ import annotations

import json
from pathlib import Path

from adapters import build_adapters_from_site_config
from orchestrator import load_site_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.soak.soak_runner import (
    SoakConfig,
    _build_injection_schedule,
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
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.completed_cycles == summary.total_cycles == 2_880
    assert summary.interrupted is False
    assert summary.snapshots_collected == 16  # 每 30 分钟采样一次，共 16 次快照
    # 扣除 2 故障 + 2 接管 + 1 急停演练周期
    assert summary.total_executions == summary.total_cycles - 5
    assert summary.execution_success_rate == 1.0
    assert summary.unavailable_cycles == 5
    # 扣除故障/急停/接管不可用周期后，可用率严格小于 1.0 且高于 99% 目标下限
    assert 0.99 <= summary.availability_ratio < 1.0
    assert summary.unexpected_failures == 0
    assert 0 < summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert 4.0 <= summary.worken_active_hours <= 8.0
    assert summary.sync_skew_samples == summary.total_executions
    assert summary.sync_skew_p95_ms <= 500.0  # 8 小时全程同步起始差 P95 <= 0.5s
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.human_review_pending_count > 0
    assert summary.pending_audit_logs_end == 0
    assert summary.offline_sync_recovered_total > 0
    assert summary.memory_peak_kib >= summary.memory_start_kib > 0
    # 严守 AimDK 状态轮询 <= 0.2 Hz（28,800s 最多 5,760 次，外加自检/恢复校验）
    assert summary.safety_polls_executed <= int(28_800 / 5.0) + 10


def test_8h_soak_step_5s_never_exceeds_wall_clock_worken():
    """回归验证 Critical #2：--step-sec 5 小于 6s 动作时长时，worken 严禁超越 8h 物理墙钟。"""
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
    assert summary.unexpected_failures == 0
    assert 0.99 <= summary.availability_ratio < 1.0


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
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.snapshots_collected == 8
    assert summary.unavailable_cycles == 0
    assert summary.availability_ratio == 1.0
    assert summary.execution_success_rate == 1.0
    assert summary.fault_count == 0
    assert summary.estop_count == 0
    assert summary.manual_takeover_count == 0
    assert summary.sync_skew_p95_ms <= 500.0
    assert summary.pending_audit_logs_end == 0


def test_short_soak_injection_schedule_is_mutually_exclusive_and_ge_one():
    """验证短周期压测（如 total_cycles=3..12）三类注入严格互斥且均 >= 1。"""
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


def test_realtime_drift_compensated_sleep_checkpoint_and_keyboard_interrupt(
    tmp_path: Path,
):
    """验证 --realtime 漂移补偿、checkpoint 原子落盘及 KeyboardInterrupt 优雅兜底。"""
    checkpoint_file = tmp_path / "realtime_checkpoint.json"
    fake_mono = [100.0]
    fake_wall = [1_765_400_000.0]
    sleep_calls: list[float] = []

    def _mono() -> float:
        return fake_mono[0]

    def _wall() -> float:
        return fake_wall[0]

    def _sleep(sec: float) -> None:
        sleep_calls.append(round(sec, 3))
        if len(sleep_calls) == 4:
            raise KeyboardInterrupt("模拟真机测试人工中断")
        # 模拟每个周期业务耗时 0.4s，验证下周期睡眠自动扣除漂移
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
        sleep_fn=_sleep,
        monotonic_fn=_mono,
        wall_time_fn=_wall,
    )

    assert summary.interrupted is True
    assert summary.completed_cycles == 3
    assert len(sleep_calls) == 4
    # 第 1 周期睡满 10.0s；因模拟业务占用 0.4s，第 2 周期漂移补偿后仅睡 9.6s
    assert sleep_calls[0] == 10.0
    assert sleep_calls[1] == 9.6
    assert checkpoint_file.exists()
    persisted = json.loads(checkpoint_file.read_text(encoding="utf-8"))
    assert persisted["interrupted"] is True
    assert persisted["completed_cycles"] == 3


def test_soak_runner_accepts_external_a3u_sim_adapter_bundle():
    """验证压测器支持直接注入吴鑫 PR #6 的 AdapterBundle 仿真端口完成联调。"""
    site_cfg = load_site_config(SITE_1F_RAMP)
    bundle = build_adapters_from_site_config(site_cfg)

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=120,
            step_interval_sec=10.0,
            snapshot_interval_sec=60,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        ),
        ports=bundle.as_orchestrator_kwargs(),
    )

    assert summary.completed_cycles == 12
    assert summary.unexpected_failures == 0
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
    assert data["planned_duration_sec"] == 3600
    assert data["availability_ratio"] < 1.0
    assert data["execution_success_rate"] == 1.0
    assert data["worken_active_ms"] <= data["simulated_elapsed_sec"] * 1000
    assert data["sync_skew_p95_ms"] <= 500.0
    assert data["pending_audit_logs_end"] == 0
