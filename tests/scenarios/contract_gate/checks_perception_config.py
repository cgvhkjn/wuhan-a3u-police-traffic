"""契约门禁组 C：编排/配置/CLI 层 (src/orchestrator, configs/) ↔ 视觉感知与离线配时层 (src/perception)。"""

from __future__ import annotations

import inspect
import json
import time
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path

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

    def recommend(option: TimingPlanOption) -> str:
        return OfflineTimingAdvisor().recommend_plan(snapshot, [option]).recommended_plan_id

    blank = recommend(plan)
    exact = recommend(plan.model_copy(update={"intersection_id": snapshot.intersection_id}))
    wrong = recommend(plan.model_copy(update={"intersection_id": "other_junction"}))
    ok = blank == exact == "PLAN_MAIN_PEAK" and wrong == "NO_VALID_DATA"
    return CheckResult(
        check_id="C12",
        severity="P0",
        boundary="Contracts/Orchestrator ↔ OfflineTimingAdvisor",
        owners=("尹文卓", "任玉印"),
        title="TimingPlanOption 默认空白 intersection_id='' 通配语义对齐",
        passed=ok,
        detail=f"直接构造方案，默认值 {plan.intersection_id!r} → {blank}，同路口 → {exact}，异路口 → {wrong}",
        files=(
            "src/perception/timing.py",
            "src/contracts/models.py",
            "src/orchestrator/state_machine.py",
        ),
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

    # 不修改系统时间。保持真实时钟对未来帧的拒绝，虚拟场景只走显式时钟接口。
    wall_ms = int(time.time() * 1000)
    wall = OfflineTimingAdvisor()
    real_id = wall.recommend_plan(
        snapshot.model_copy(update={"timestamp_ms": wall_ms}), [plan]
    ).recommended_plan_id
    future_id = wall.recommend_plan(snapshot, [plan]).recommended_plan_id
    options = {}
    if "clock_ms_fn" in inspect.signature(OfflineTimingAdvisor).parameters:
        options["clock_ms_fn"] = lambda: virtual_now_ms
    advisor = OfflineTimingAdvisor(**options)
    kwargs = {}
    if "now_ms" in inspect.signature(advisor.recommend_plan).parameters:
        kwargs["now_ms"] = virtual_now_ms
    virtual_id = advisor.recommend_plan(snapshot, [plan], **kwargs).recommended_plan_id
    ok = (
        real_id == virtual_id == "PLAN_MAIN_PEAK"
        and future_id == "NO_VALID_DATA"
        and bool(options or kwargs)
    )
    return CheckResult(
        check_id="C13",
        severity="P1",
        boundary="Orchestrator/SoakClock ↔ OfflineTimingAdvisor",
        owners=("尹文卓", "任玉印"),
        title="虚拟时钟 now_ms（8h 加速压测/回放时间戳）与配时器时钟协议对齐",
        passed=ok,
        detail=(
            f"墙钟当前帧 → {real_id}，墙钟未来帧 → {future_id}，"
            f"虚拟时钟接口可用={bool(options or kwargs)}，+2h 回放 → {virtual_id}"
        ),
        files=("src/perception/timing.py", "src/orchestrator/state_machine.py"),
    )


def _strict_cli_error(root: Path, site: Path, kb: Path, site_id: str) -> str:
    """直接调用当前快照的 CLI 入口，核对实际加载的文件与站点。"""
    from orchestrator import cli

    out, err = StringIO(), StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        try:
            code = cli.main(
                [
                    "validate-config",
                    str(site),
                    "--strict-production",
                    "--actions",
                    str(root / "configs/approved_actions.yaml"),
                    "--timing-plans",
                    str(root / "configs/traffic_timing_plans_template.yaml"),
                ]
            )
        except SystemExit as exc:
            return f"严格 CLI 参数解析退出 {exc.code}"
    try:
        report = json.loads(out.getvalue() if code == 0 else err.getvalue())
    except ValueError:
        return f"严格 CLI 未返回有效 JSON（退出码 {code}）"
    if not isinstance(report, dict):
        return "严格 CLI 报告结构无效"
    if code != 0 or report.get("status") != "PASS":
        return str(report.get("error") or f"严格 CLI 未通过（退出码 {code}）")
    if (
        report.get("strict_production") is not True
        or not site_id
        or report.get("site_id") != site_id
    ):
        return "未确认严格模式或站点不一致"
    count = report.get("approved_kb_docs_count")
    resolved = report.get("resolved_kb_path")
    if (
        type(count) is not int
        or count < 1
        or not resolved
        or Path(resolved).resolve() != kb.resolve()
    ):
        return "无本站正式条目或 CLI 实际加载路径与声明不一致"
    return ""


def _check_c14_site_yaml_kb_paths_and_cli(root: Path) -> CheckResult:
    """保留全部路径检查，另行验证进场门禁，避免用普通仿真校验替代。"""
    yaml_files = (
        "configs/scene_template.yaml",
        "configs/sites/jiangan_1f_ramp_junction_sim.yaml",
        "configs/sites/jiangan_8f_hall_sim.yaml",
    )
    errors: dict[str, list[str]] = {}
    for rel in yaml_files:
        site = root / rel
        if not site.is_file():
            errors.setdefault("站点文件缺失", []).append(site.name)
            continue
        data = yaml.safe_load(site.read_text(encoding="utf-8")) or {}
        kb_rel = str((data.get("hall_service") or {}).get("knowledge_base_path", "") or "").strip()
        kb = root / kb_rel
        if not kb_rel or not kb.is_file():
            errors.setdefault(f"知识库文件缺失 {kb_rel!r}", []).append(site.name)
        error = _strict_cli_error(root, site, kb, (data.get("site") or {}).get("site_id", ""))
        if error:
            errors.setdefault(f"严格 CLI 拒绝（{error}）", []).append(site.name)

    details = [
        ("全部三份配置" if len(names) == len(yaml_files) else "、".join(names)) + " " + msg
        for msg, names in errors.items()
    ]
    return CheckResult(
        check_id="C14",
        severity="P0",
        boundary="Configs/CLI ↔ HallKnowledgeBase",
        owners=("任玉印", "汪佩琦", "简浩"),
        title="站点知识库文件与进场严格 CLI（模板、1F、8F）",
        passed=not errors,
        detail="；".join(details) or "三份配置路径及严格进场校验通过",
        files=yaml_files + ("configs/approved_actions.yaml", "src/orchestrator/cli.py"),
    )
