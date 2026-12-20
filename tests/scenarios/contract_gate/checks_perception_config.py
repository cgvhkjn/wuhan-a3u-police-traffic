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


_SITES = {
    "configs/scene_template.yaml": "wuhan_jiangan_template",
    "configs/sites/jiangan_1f_ramp_junction_sim.yaml": "wuhan_jiangan_1f_ramp_junction_sim",
    "configs/sites/jiangan_8f_hall_sim.yaml": "wuhan_jiangan_8f_hall_sim",
}
_KB = "configs/hall_kb_approved.yaml"
_ACTIONS = "configs/approved_actions.yaml"
_PLANS = "configs/traffic_timing_plans_template.yaml"


class _UniqueLoader(yaml.SafeLoader):
    """拒绝重复键覆盖站点、审批字段或材料路径。"""

    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep=deep)
        if len(result) != len(node.value):
            raise ValueError("YAML 含重复键")
        return result


def _load(path: Path):
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueLoader)


def _check_paths(root: Path, site: Path, data: dict) -> None:
    """交付包路径相对仓库根目录。CLI 逐级向上查找时也必须命中同一文件。"""
    for section, key, expected in (
        ("hall_service", "knowledge_base_path", _KB),
        ("traffic_publicity", "action_script_path", _ACTIONS),
        ("traffic_timing", "offline_plans_path", _PLANS),
    ):
        group = data.get(section)
        value = group.get(key) if isinstance(group, dict) else None
        if value != expected:
            raise ValueError(f"{section}.{key} 必须指向交付包内 {expected}")
        artifact = root / expected
        if artifact.resolve() != artifact:
            raise ValueError(f"{expected} 存在链接重定向")
    # PR #43 从配置目录开始搜索祖先，不得读取遮蔽文件或回退到包外。
    for parent in site.parents:
        candidate = parent / _KB
        if candidate.exists():
            if candidate != root / _KB:
                raise ValueError("严格 CLI 会优先命中其他同名知识库")
            break


def _formal_count(kb: Path, site_id: str) -> int:
    """即使 CLI 在动作审批处提前退出，也独立验收本次绑定的实际大厅加载器。"""
    from hall_service.knowledge_base import ApprovedKnowledgeBase

    raw = _load(kb)
    if isinstance(raw, dict) and raw.get("demo_only", False) is not False:
        raise ValueError("拒绝演示库或非布尔 demo_only")
    documents = raw.get("documents") if isinstance(raw, dict) else raw
    if not isinstance(documents, list) or not documents:
        raise ValueError("知识库缺少有效 documents")
    for doc in documents:
        if not isinstance(doc, dict):
            raise TypeError("知识库条目结构无效")
        if doc.get("status") == "approved":
            reviewer = str(doc.get("approved_by") or "").upper()
            if any(marker in reviewer for marker in ("待确认", "TODO", "TBD", "PLACEHOLDER")):
                raise ValueError("知识库含占位审核人")
    try:
        bound = ApprovedKnowledgeBase.from_yaml_file(kb, allow_demo=False, site_id=site_id)
    except (ValueError, TypeError, KeyError) as exc:
        raise ValueError("大厅正式加载器拒绝知识库") from exc
    count = bound.doc_count
    if type(count) is not int or count < 1 or bound.health_check() is not True:
        raise ValueError("大厅正式加载器无本站有效审核条目")
    return count


def _strict_cli_error(
    root: Path, site: Path, kb: Path, site_id: str, *, counts: tuple[int, int, int]
) -> str:
    """执行快照 CLI 并比对实际工件，拒绝缺少严格模式证据的旧版成功报告。"""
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
                    str(root / _ACTIONS),
                    "--timing-plans",
                    str(root / _PLANS),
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
    if type(code) is not int or code != 0 or report.get("status") != "PASS":
        return str(report.get("error") or f"严格 CLI 未通过（退出码 {code}）")
    if (
        report.get("strict_production") is not True
        or report.get("compliance_verified") is not True
        or not site_id
        or report.get("site_id") != site_id
    ):
        return "未确认严格模式、合规性或站点不一致"
    resolved = report.get("resolved_kb_path")
    if (
        not isinstance(resolved, str)
        or not Path(resolved).is_absolute()
        or Path(resolved) != kb.resolve()
    ):
        return "CLI 实际加载路径与声明不一致"
    keys = ("approved_kb_docs_count", "approved_actions_count", "offline_timing_plans_count")
    for key, expected in zip(keys, counts, strict=True):
        count = report.get(key)
        if type(count) is not int or count < 1 or count != expected:
            return f"{key} 缺失、为空或与独立加载结果不一致"
    return ""


def _site_evidence(root: Path, rel: str, site_id: str) -> tuple[list[str], str]:
    from orchestrator.config_loader import load_approved_actions, load_offline_timing_plans

    site = root / rel
    if site.resolve() != site or not site.is_file():
        return ["站点文件缺失或重定向"], ""
    data = _load(site)
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("site"), dict)
        or data["site"].get("site_id") != site_id
    ):
        return ["站点配置结构或 site_id 与点位不匹配"], ""
    _check_paths(root, site, data)
    errors = []
    counts = []
    for path, loader in (
        (_KB, lambda path: _formal_count(path, site_id)),
        (_ACTIONS, lambda path: len(load_approved_actions(path))),
        (_PLANS, lambda path: len(load_offline_timing_plans(path))),
    ):
        count = 0
        if not (root / path).is_file():
            errors.append(f"缺少文件 {path}")
        else:
            try:
                if path != _KB:
                    _load(root / path)
                count = loader(root / path)
                if count < 1:
                    errors.append(f"{path} 无有效记录")
            except (ValueError, OSError, yaml.YAMLError, TypeError, KeyError) as exc:
                reason = str(exc) if type(exc) is ValueError and path == _KB else type(exc).__name__
                errors.append(f"{path} 拒绝（{reason}）")
        counts.append(count)
    error = _strict_cli_error(root, site, root / _KB, site_id, counts=tuple(counts))
    if error:
        errors.append(f"严格 CLI 拒绝（{error}）")
    return errors, f"{site_id} 本站正式条目/可解析动作/配时={counts[0]}/{counts[1]}/{counts[2]}"


def _check_c14_site_yaml_kb_paths_and_cli(root: Path) -> CheckResult:
    root = root.resolve()
    errors: dict[str, list[str]] = {}
    evidence = []
    for rel, site_id in _SITES.items():
        try:
            failures, detail = _site_evidence(root, rel, site_id)
        except (OSError, yaml.YAMLError, ValueError, RuntimeError, OverflowError) as exc:
            failures = [
                str(exc)
                if type(exc) is ValueError
                else f"配置读取或解析失败（{type(exc).__name__}）"
            ]
            detail = ""
        for message in failures:
            errors.setdefault(message, []).append(Path(rel).name)
        if detail:
            evidence.append(detail)
    details = [
        ("全部三份配置" if len(names) == len(_SITES) else "、".join(names)) + " " + msg
        for msg, names in errors.items()
    ]
    return CheckResult(
        check_id="C14",
        severity="P0",
        boundary="Configs/CLI ↔ HallKnowledgeBase",
        owners=("任玉印", "汪佩琦", "简浩"),
        title="站点配置、正式库、路径与严格 CLI 一致性（模板、1F、8F）",
        passed=not errors,
        detail="；".join([*details, *evidence]),
        files=(
            *_SITES,
            _KB,
            _ACTIONS,
            _PLANS,
            "src/orchestrator/cli.py",
            "src/hall_service/knowledge_base.py",
        ),
    )
