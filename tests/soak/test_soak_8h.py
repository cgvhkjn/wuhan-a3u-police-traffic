"""8 小时连续运行压测自动化回归测试（Issue #2｜tests/soak/）。

使用虚拟时钟在毫秒~秒级完成完整 8 小时（28,800s）连续业务周期验证，
确保兼容 GitHub Actions CI（避免阻塞超时），同时验证 `get_runtime_snapshot()` 指标链路。
"""

from __future__ import annotations

import json
from pathlib import Path

from tests.scenarios.conftest import SITE_1F_RAMP, SITE_8F_HALL
from tests.soak.soak_runner import SoakConfig, run_soak_test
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
    assert summary.snapshots_collected == 16  # 每 30 分钟采样一次，共 16 次快照
    assert summary.total_executions == summary.total_cycles - 5  # 扣除 2 故障 + 2 接管 + 1 急停演练周期
    assert summary.availability_ratio == 1.0
    assert summary.worken_active_ms > 0
    assert summary.worken_active_hours >= 4.0
    assert summary.sync_skew_samples == summary.total_executions
    assert summary.sync_skew_p95_ms <= 500.0  # 8 小时全程同步起始差 P95 <= 0.5s
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.human_review_pending_count > 0
    assert summary.pending_audit_logs_end == 0
    assert summary.offline_sync_recovered_total > 0
    # 严守 AimDK 状态轮询 <= 0.2 Hz（28,800s 最多 5,760 次，外加自检/恢复校验）
    assert summary.safety_polls_executed <= int(28_800 / 5.0) + 10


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
    assert summary.availability_ratio == 1.0
    assert summary.fault_count == 0
    assert summary.estop_count == 0
    assert summary.manual_takeover_count == 0
    assert summary.sync_skew_p95_ms <= 500.0
    assert summary.pending_audit_logs_end == 0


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
    assert data["sync_skew_p95_ms"] <= 500.0
    assert data["pending_audit_logs_end"] == 0
