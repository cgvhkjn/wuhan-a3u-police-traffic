"""契约门禁组 C：编排/配置/CLI 层 (src/orchestrator, configs/) ↔ 视觉感知与离线配时层 (src/perception)。"""

from __future__ import annotations

from pathlib import Path
import time
import yaml

from .models import CheckResult


def run_perception_and_config_checks(root: Path) -> list[CheckResult]:
    return [
        _check_c12_blank_intersection_id_wildcard(),
        _check_c13_virtual_clock_timing_snapshot(),
        _check_c14_site_yaml_kb_paths_and_cli(root),
    ]


def _check_c12_blank_intersection_id_wildcard() -> CheckResult:
    """C12: TimingPlanOption(intersection_id='') 默认空串在 OfflineTimingAdvisor 中与编排器通配语义一致。"""
    from contracts.models import TimingPlanOption, TrafficFlowSnapshot
    from perception.timing import OfflineTimingAdvisor

    now_ms = int(time.time() * 1000)
    plan = TimingPlanOption(
        plan_id="PLAN_MAIN_PEAK",
        name="主路高峰优先方案",
        applicable_periods=["07:00-09:30"],
        cycle_sec=100,
        main_green_sec=60,
        branch_green_sec=25,
        pedestrian_green_sec=15,
        trigger_conditions={"min_main_queue": 8},
    )
    snap_kwargs: dict[str, object] = {
        "intersection_id": "jiangan_sim_t_junction_01",
        "period_label": "07:30-08:30",
        "main_queue_len": 12,
        "branch_queue_len": 3,
        "pedestrian_count": 4,
        "timestamp_ms": now_ms,
    }
    if "source_site_id" in TrafficFlowSnapshot.model_fields:
        snap_kwargs["source_site_id"] = "wuhan_jiangan_1f_ramp_junction_sim"
    snapshot = TrafficFlowSnapshot(**snap_kwargs)

    rec = OfflineTimingAdvisor().recommend_plan(snapshot, [plan])
    ok = rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    return CheckResult(
        check_id="C12",
        severity="P0",
        boundary="Contracts/Orchestrator ↔ OfflineTimingAdvisor",
        owners=("尹文卓", "任玉印"),
        title="TimingPlanOption 默认空白 intersection_id='' 通配语义对齐",
        passed=ok,
        detail=(
            "默认 intersection_id='' 方案正常匹配推荐 PLAN_MAIN_PEAK"
            if ok
            else f"默认 intersection_id='' 被 OfflineTimingAdvisor 拒绝，返回 recommended_plan_id={rec.recommended_plan_id!r}（{rec.rationale}），与编排器 state_machine.py 通配放行语义相反"
        ),
        files=("src/perception/timing.py", "src/contracts/models.py", "src/orchestrator/state_machine.py"),
    )


def _check_c13_virtual_clock_timing_snapshot() -> CheckResult:
    """C13: 虚拟推进时钟（如 8h 加速压测超前墙钟 2 小时）下，有效车流快照不被墙钟 time.time() 误判为无效。"""
    from contracts.models import TimingPlanOption, TrafficFlowSnapshot
    from perception.timing import OfflineTimingAdvisor

    virtual_now_ms = int(time.time() * 1000) + 2 * 3600 * 1000
    plan = TimingPlanOption(
        plan_id="PLAN_MAIN_PEAK",
        name="主路高峰优先方案",
        intersection_id="jiangan_sim_t_junction_01",
        applicable_periods=["07:00-09:30"],
        cycle_sec=100,
        main_green_sec=60,
        branch_green_sec=25,
        pedestrian_green_sec=15,
        trigger_conditions={"min_main_queue": 8},
    )
    snap_kwargs: dict[str, object] = {
        "intersection_id": "jiangan_sim_t_junction_01",
        "period_label": "07:30-08:30",
        "main_queue_len": 12,
        "branch_queue_len": 3,
        "pedestrian_count": 4,
        "timestamp_ms": virtual_now_ms,
    }
    if "source_site_id" in TrafficFlowSnapshot.model_fields:
        snap_kwargs["source_site_id"] = "wuhan_jiangan_1f_ramp_junction_sim"
    snapshot = TrafficFlowSnapshot(**snap_kwargs)

    rec = OfflineTimingAdvisor().recommend_plan(snapshot, [plan])
    ok = rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    return CheckResult(
        check_id="C13",
        severity="P1",
        boundary="Orchestrator/SoakClock ↔ OfflineTimingAdvisor",
        owners=("尹文卓", "任玉印"),
        title="虚拟时钟 now_ms（8h 加速压测/回放时间戳）与配时器时钟协议对齐",
        passed=ok,
        detail=(
            "虚拟时钟快照正常产出配时建议"
            if ok
            else f"虚拟时钟快照 (墙钟+2h) 被 OfflineTimingAdvisor 硬编码 time.time() 误判为无效帧，返回 {rec.recommended_plan_id!r}"
        ),
        files=("src/perception/timing.py", "src/orchestrator/state_machine.py"),
    )


def _check_c14_site_yaml_kb_paths_and_cli(root: Path) -> CheckResult:
    """C14: 三份声明式站点 YAML 的 hall_service.knowledge_base_path 真实存在且 CLI 进场校验路径贯通。"""
    yaml_files = (
        "configs/scene_template.yaml",
        "configs/sites/jiangan_1f_ramp_junction_sim.yaml",
        "configs/sites/jiangan_8f_hall_sim.yaml",
    )
    missing: list[str] = []
    for rel in yaml_files:
        p = root / rel
        if not p.exists():
            missing.append(f"{rel} 文件缺失")
            continue
        data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
        kb_rel = str((data.get("hall_service") or {}).get("knowledge_base_path", "") or "").strip()
        if not kb_rel:
            missing.append(f"{rel} 未配置 hall_service.knowledge_base_path")
        elif not (root / kb_rel).exists():
            missing.append(f"{rel} 指向不存在的 {kb_rel!r}")

    passed = len(missing) == 0
    return CheckResult(
        check_id="C14",
        severity="P0",
        boundary="Configs/CLI ↔ HallKnowledgeBase",
        owners=("任玉印", "汪佩琦"),
        title="站点 YAML knowledge_base_path 路径真实存在性与 CLI 严格校验对齐",
        passed=passed,
        detail="全部站点配置知识库路径均真实存在" if passed else "；".join(missing),
        files=yaml_files + ("src/orchestrator/cli.py",),
    )
