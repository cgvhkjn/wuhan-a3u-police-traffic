"""跨点位声明式配置迁移验收测试（Issue #2｜对应加分项 04-12）。

验证：
1. `configs/sites/` 至少包含 2 套完整点位配置且全部通过 `orchestrator.cli validate-config`；
2. 两套点位配置均可由尹文卓 PR #7 `perception.load_scene_config` 直接无损加载，
   且车道多边形、两点线段停止线与 helmet/no_parking 多边形区域在像素坐标系下真实有效；
3. 8 楼室内大厅模拟点位与一层门洞坡道路口模拟点位的场地物理约束字段准确区分；
4. 零代码改动即可基于声明式 YAML 在两套点位间完成 `MissionOrchestrator` 装配与自检闭环；
5. 任意违规红线开关或超频轮询参数均会被校验 CLI 明确拦截（返回码 1）。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from contracts import HallQueryRequest, LampPhase, SceneMode, SignalLampState
from orchestrator import load_site_config
from orchestrator.cli import main as cli_main
from perception import load_scene_config
from perception.calibration import lane_of_point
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


@pytest.mark.parametrize(
    "site", [REPO_ROOT / "configs/scene_template.yaml", SITE_1F_RAMP, SITE_8F_HALL]
)
def test_migration_binds_release_paths_and_rejects_placeholder_actions(
    site, tmp_path, monkeypatch, capsys
):
    """点位迁移不得改用演示库或依赖当前目录。正式材料由 C14 在交付包内复验。"""
    raw = yaml.safe_load(site.read_text(encoding="utf-8"))
    assert raw["hall_service"]["knowledge_base_path"] == "configs/hall_kb_approved.yaml"
    assert REPO_ROOT / raw["traffic_publicity"]["action_script_path"] == APPROVED_ACTIONS_YAML
    assert REPO_ROOT / raw["traffic_timing"]["offline_plans_path"] == TIMING_PLANS_YAML
    # 使用临时副本固定反例，正式审批到位后本测试仍需拒绝占位动作。
    actions = yaml.safe_load(APPROVED_ACTIONS_YAML.read_text(encoding="utf-8"))
    actions["actions"][0]["approved_by"] = "TBD"
    invalid = tmp_path / "invalid-actions.yaml"
    invalid.write_text(yaml.safe_dump(actions, allow_unicode=True), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    rc = cli_main(
        [
            "validate-config",
            str(site),
            "--strict-production",
            "--actions",
            str(invalid),
            "--timing-plans",
            str(TIMING_PLANS_YAML),
        ]
    )
    report = json.loads(capsys.readouterr().err)
    assert rc == 1 and report["status"] == "FAIL"
    assert (
        "approved_by" in report["error"] and actions["actions"][0]["action_id"] in report["error"]
    )


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL])
def test_migration_reads_back_each_lane_stop_line(site, tmp_path):
    """只改简写不能覆盖显式车道。按 roi_id 验证主道与支道实际生效的端点。"""
    raw = yaml.safe_load(site.read_text(encoding="utf-8"))
    perception = raw["perception"]
    target = tmp_path / site.name

    def read_back():
        target.write_text(yaml.safe_dump(raw, allow_unicode=True), encoding="utf-8")
        return {lane.roi_id: lane.stop_line for lane in load_scene_config(target).lanes}

    original = read_back()
    perception["roi_polygons"]["stop_line"] = [[0, 1], [2, 3]]
    assert read_back() == original

    expected = {}
    for lane in perception["lanes"]:
        points = [(x + 1, y + 1) for x, y in lane["stop_line"]]
        lane["stop_line"] = points
        expected[lane["roi_id"]] = tuple(points)
    assert expected != original
    assert read_back() == expected


def test_both_site_configs_load_cleanly_in_pr7_perception_scene_loader():
    """回归 H1：两套站点 YAML 均可直接装配 PR #7 SceneConfig，且车道、两点停止线与区域几何有效。"""
    hall_scene = load_scene_config(SITE_8F_HALL)
    assert hall_scene.scene_id == "wuhan_jiangan_8f_hall_sim"
    assert len(hall_scene.lanes) >= 1
    assert hall_scene.lanes[0].stop_line is not None
    assert len(hall_scene.lanes[0].stop_line) == 2
    assert lane_of_point(hall_scene, (320, 400)) is not None
    assert hall_scene.zone_for((320, 260)) is not None
    assert len(hall_scene.zones_of_kind("helmet_zone")) >= 1
    assert len(hall_scene.zones_of_kind("no_parking_zone")) >= 1

    ramp_scene = load_scene_config(SITE_1F_RAMP)
    assert ramp_scene.scene_id == "wuhan_jiangan_1f_ramp_junction_sim"
    assert len(ramp_scene.lanes) >= 2  # 主干道 + 门洞支路
    for lane in ramp_scene.lanes:
        assert lane.stop_line is not None
        assert len(lane.stop_line) == 2
    main_lane = lane_of_point(ramp_scene, (320, 390))
    assert main_lane is not None
    assert main_lane.roi_id == "ramp_1f_main_lane"
    branch_mid_lane = lane_of_point(ramp_scene, (390, 280))
    branch_head_lane = lane_of_point(ramp_scene, (382, 280))
    assert branch_mid_lane is not None
    assert branch_mid_lane.roi_id == "ramp_1f_branch_lane"
    assert branch_head_lane is not None
    assert branch_head_lane.roi_id == "ramp_1f_branch_lane"
    assert ramp_scene.zone_for((300, 240)) is not None
    assert len(ramp_scene.zones_of_kind("helmet_zone")) >= 1
    assert len(ramp_scene.zones_of_kind("no_parking_zone")) >= 1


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
    orch_hall, _ = build_scenario_orchestrator(SITE_8F_HALL)
    hall_check = orch_hall.run_self_check(now_ms=1_000, operator_id="op_jh")
    assert hall_check.passed is True
    assert orch_hall.scene == SceneMode.IDLE

    qa_res = orch_hall.handle_hall_query(
        HallQueryRequest(query_text="驾驶证期满换证需要带哪些材料？", timestamp_ms=1_500)
    )
    assert qa_res.needs_human_review is False
    assert orch_hall.get_runtime_snapshot()["site_id"] == "wuhan_jiangan_8f_hall_sim"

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
    assert (
        orch_ramp.get_runtime_snapshot()["site_id"]
        == "wuhan_jiangan_1f_ramp_junction_sim"
    )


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
        (
            "site:\n  site_id: bad5\n  site_name: bad5\n"
            "polling_guard:\n  audio_poll_interval_sec: 1.0\n"
        ),
        (
            "site:\n  site_id: bad6\n  site_name: bad6\n"
            "polling_guard:\n  nav_poll_interval_sec: 1.0\n"
        ),
    ],
)
def test_validate_config_cli_rejects_redline_and_polling_violations(
    tmp_path: Path, bad_yaml: str
):
    bad_file = tmp_path / "invalid_site.yaml"
    bad_file.write_text(bad_yaml, encoding="utf-8")
    assert cli_main(["validate-config", str(bad_file)]) == 1
