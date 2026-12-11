"""跨点位声明式配置迁移验收测试（Issue #2｜对应加分项 04-12）。

验证：
1. `configs/sites/` 至少包含 2 套完整点位配置且全部通过 `orchestrator.cli validate-config`；
2. 8 楼室内大厅模拟点位与一层门洞坡道路口模拟点位的场地物理约束字段准确区分；
3. 零代码改动即可基于声明式 YAML 在两套点位间完成 `MissionOrchestrator` 装配与自检闭环；
4. 任意违规红线开关或超频轮询参数均会被校验 CLI 明确拦截（返回码 1）。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from contracts import HallQueryRequest, LampPhase, SceneMode, SignalLampState
from orchestrator import load_site_config
from orchestrator.cli import main as cli_main
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    REPO_ROOT,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    TIMING_PLANS_YAML,
    build_scenario_orchestrator,
)


def test_all_site_configs_pass_cli_redline_validation():
    site_dir = REPO_ROOT / "configs" / "sites"
    site_files = sorted(site_dir.glob("*.yaml"))
    assert len(site_files) >= 2, "Issue #2 要求 configs/sites/ 至少编写 2 套跨点位配置"

    seen_site_ids: set[str] = set()
    for path in site_files:
        rc = cli_main(
            [
                "validate-config",
                str(path),
                "--actions",
                str(APPROVED_ACTIONS_YAML),
                "--timing-plans",
                str(TIMING_PLANS_YAML),
            ]
        )
        assert rc == 0, f"点位配置未通过红线校验: {path.name}"
        cfg = load_site_config(path)
        assert cfg.site_id not in seen_site_ids, f"点位 site_id 重复: {cfg.site_id}"
        seen_site_ids.add(cfg.site_id)
        assert cfg.network_mode == "offline_lan"
        assert cfg.prefer_offline_audio is True
        assert cfg.polling_guard.alert_poll_interval_sec >= 5.0
        assert cfg.polling_guard.audio_poll_interval_sec >= 1.1
        assert cfg.polling_guard.nav_poll_interval_sec >= 1.1


def test_two_site_configs_capture_distinct_jiangan_venue_constraints():
    hall_cfg = load_site_config(SITE_8F_HALL)
    ramp_cfg = load_site_config(SITE_1F_RAMP)

    assert hall_cfg.site_id == "wuhan_jiangan_8f_hall_sim"
    assert hall_cfg.indoor_floor_protection_required is True
    assert hall_cfg.outdoor_slope_present is False
    assert len(hall_cfg.windows) >= 3

    assert ramp_cfg.site_id == "wuhan_jiangan_1f_ramp_junction_sim"
    assert ramp_cfg.indoor_floor_protection_required is False
    assert ramp_cfg.outdoor_slope_present is True
    assert len(ramp_cfg.windows) >= 2


def test_declarative_cross_site_migration_smoke_between_8f_and_1f():
    # 点位 1：8 楼室内大厅模拟点位自检 + 受控问答闭环
    orch_hall, _ = build_scenario_orchestrator(SITE_8F_HALL)
    hall_check = orch_hall.run_self_check(now_ms=1_000, operator_id="op_jh")
    assert hall_check.passed is True
    assert orch_hall.scene == SceneMode.IDLE

    qa_res = orch_hall.handle_hall_query(
        HallQueryRequest(query_text="驾驶证期满换证需要带哪些材料？", timestamp_ms=1_500)
    )
    assert qa_res.needs_human_review is False
    assert orch_hall.get_runtime_snapshot()["site_id"] == "wuhan_jiangan_8f_hall_sim"

    # 点位 2：仅切换 YAML 路径迁移至一层门洞坡道路口点位，零代码修改完成宣传+配时研判闭环
    orch_ramp, ramp_ports = build_scenario_orchestrator(SITE_1F_RAMP)
    ramp_check = orch_ramp.run_self_check(now_ms=2_000, operator_id="op_jh")
    assert ramp_check.passed is True

    ramp_ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=2_400)
    pub_dec = orch_ramp.handle_traffic_publicity_step(now_ms=2_500)
    assert pub_dec.executed is True
    assert pub_dec.receipt is not None
    assert pub_dec.receipt.audio_mode == "offline_media"

    rec = orch_ramp.handle_traffic_timing_step(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="08:00-09:00",
        now_ms=3_000,
    )
    assert rec.simulation_only is True
    assert orch_ramp.get_runtime_snapshot()["site_id"] == "wuhan_jiangan_1f_ramp_junction_sim"


@pytest.mark.parametrize(
    "bad_yaml",
    [
        (
            "site:\n  site_id: bad1\n  site_name: bad1\n"
            "compliance:\n  allow_real_traffic_command: true\n"
        ),
        (
            "site:\n  site_id: bad2\n  site_name: bad2\n"
            "compliance:\n  allow_identity_recognition: true\n"
        ),
        (
            "site:\n  site_id: bad3\n  site_name: bad3\n"
            "compliance:\n  require_human_review: false\n"
        ),
        (
            "site:\n  site_id: bad4\n  site_name: bad4\n"
            "polling_guard:\n  alert_poll_interval_sec: 1.0\n"
        ),
    ],
)
def test_validate_config_cli_rejects_redline_and_polling_violations(
    tmp_path: Path, bad_yaml: str
):
    bad_file = tmp_path / "invalid_site.yaml"
    bad_file.write_text(bad_yaml, encoding="utf-8")
    assert cli_main(["validate-config", str(bad_file)]) == 1
