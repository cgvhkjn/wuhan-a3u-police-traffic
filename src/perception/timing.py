"""交警离线红绿灯方案研判（WH-P1）。

输入只有匿名车流快照与交警队提供的离线方案；输出仅为模拟推荐，
``simulation_only`` 永远为 True，绝不接入真实信号控制系统。

评分类别来自队长 964e3f0 新增的 TimingPlanOption.trigger_conditions；
同时结合物理配时参数（cycle_sec 与主路/支路/行人绿信比）做确定性排序，
不使用易误命中的中文子串（如 "主支路" 误中 "支路"）。
"""

from __future__ import annotations

import time
from typing import Any, Callable

from contracts.models import (
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
)


def _parse_period(period: str) -> tuple[int, int] | None:
    try:
        start, end = period.split("-", 1)
        sh, sm = (int(x) for x in start.strip().split(":"))
        eh, em = (int(x) for x in end.strip().split(":"))
        return sh * 60 + sm, eh * 60 + em
    except (ValueError, AttributeError):
        return None


def _period_matches(now: str, applicable: str) -> bool:
    if now == applicable:
        return True
    a, b = _parse_period(now), _parse_period(applicable)
    if a is None or b is None:
        return False
    return a[0] < b[1] and b[0] < a[1]


# 风险触发类条件：占道 / 压线 / 行人密集。命中时权重显著高于常规流量条件，
# 以保证"占道"等安全风险出现时，安全疏导方案优先于纯平峰/干道提速方案。
_RISK_TRIGGER_KEYS = frozenset(
    {"or_obstruction_detected", "or_line_pressing", "min_pedestrians"}
)
_RISK_SCORE = 6.0
_NORMAL_SCORE = 2.0
MAX_FLOW_SNAPSHOT_AGE_MS = 60_000


def _plan_matches_intersection(
    snapshot: TrafficFlowSnapshot, plan: TimingPlanOption
) -> bool:
    """允许旧版或未限定路口的方案，已限定路口的方案须匹配快照。"""

    plan_intersection_id = getattr(plan, "intersection_id", None)
    if plan_intersection_id is None:
        return True
    if not isinstance(plan_intersection_id, str):
        return False
    plan_intersection_id = plan_intersection_id.strip()
    return not plan_intersection_id or plan_intersection_id == snapshot.intersection_id.strip()


def _has_risk(snapshot: TrafficFlowSnapshot) -> bool:
    """当前态势是否存在安全风险（占道 / 压线）。"""
    return snapshot.obstruction_detected or snapshot.line_pressing_count > 0


def _trigger_score(snapshot: TrafficFlowSnapshot, cond: dict[str, Any]) -> float:
    """按 trigger_conditions 精确匹配；未知键忽略，不臆测。"""

    score = 0.0
    main, branch, ped = (
        snapshot.main_queue_len,
        snapshot.branch_queue_len,
        snapshot.pedestrian_count,
    )
    risk_now = _has_risk(snapshot)
    checks: list[tuple[str, bool]] = []
    if isinstance(cond.get("min_main_queue"), (int, float)):
        checks.append(("min_main_queue", main >= cond["min_main_queue"]))
    if isinstance(cond.get("max_main_queue"), (int, float)):
        checks.append(("max_main_queue", main <= cond["max_main_queue"]))
    if isinstance(cond.get("min_branch_queue"), (int, float)):
        checks.append(("min_branch_queue", branch >= cond["min_branch_queue"]))
    if isinstance(cond.get("max_branch_queue"), (int, float)):
        checks.append(("max_branch_queue", branch <= cond["max_branch_queue"]))
    if isinstance(cond.get("min_pedestrians"), (int, float)):
        checks.append(("min_pedestrians", ped >= cond["min_pedestrians"]))
    if isinstance(cond.get("max_pedestrians"), (int, float)):
        checks.append(("max_pedestrians", ped <= cond["max_pedestrians"]))
    if cond.get("or_obstruction_detected") is True:
        checks.append(("or_obstruction_detected", snapshot.obstruction_detected))
    if cond.get("or_line_pressing") is True:
        checks.append(("or_line_pressing", snapshot.line_pressing_count > 0))

    for key, matched in checks:
        if not matched:
            continue
        if key in _RISK_TRIGGER_KEYS:
            score += _RISK_SCORE
        elif key.startswith("max_") and risk_now:
            # 安全风险出现时，纯"上限/低流量"条件不再加分：零排队但占道
            # 的平峰方案不应压过安全疏导方案（V04）。
            continue
        else:
            score += _NORMAL_SCORE
    return score


class OfflineTimingAdvisor:
    """基于规则的可解释方案匹配器，规则来源为交警队离线配时文档。"""

    def __init__(self, *, clock_ms_fn: Callable[[], int] | None = None) -> None:
        self._clock_ms_fn = clock_ms_fn

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        if not plans:
            raise ValueError("离线红绿灯方案库为空，拒绝输出配时建议")

        # V03 数据有效性门禁：无帧/陈旧帧/源降级时，get_flow_snapshot 返回
        # timestamp_ms=0 的无效快照。此时不输出正常方案与效果估计，降级为
        # 转人工复核的推荐（仍保持 simulation_only，绝不接真实信控）。
        now_ms = self._clock_ms_fn() if self._clock_ms_fn is not None else None
        if not self._snapshot_valid(snapshot, now_ms=now_ms):
            return TimingRecommendation(
                intersection_id=snapshot.intersection_id,
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name="无有效车流数据，暂不推荐",
                rationale=(
                    "帧数据缺失、陈旧或视觉源降级，未生成配时建议与效果估计，"
                    "请人工复核；仅用于本地模拟验证，禁止接入真实信号控制系统。"
                ),
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )

        intersection_plans = [
            plan for plan in plans if _plan_matches_intersection(snapshot, plan)
        ]
        eligible_plans = [
            plan
            for plan in intersection_plans
            if any(
                _period_matches(snapshot.period_label, period)
                for period in plan.applicable_periods
            )
        ]
        if not eligible_plans:
            reason = (
                "离线方案路口不匹配"
                if not intersection_plans
                else "当前时段没有适用的离线方案"
            )
            return TimingRecommendation(
                intersection_id=snapshot.intersection_id,
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name="无适用离线方案，暂不推荐",
                rationale=(
                    f"{reason}，未生成配时建议与效果估计，"
                    "请人工复核；仅用于本地模拟验证，禁止接入真实信号控制系统。"
                ),
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )

        scored: list[tuple[float, int, TimingPlanOption]] = []
        for index, plan in enumerate(eligible_plans):
            scored.append((self._score(snapshot, plan), index, plan))
        scored.sort(key=lambda item: (-item[0], item[1]))
        chosen = scored[0][2]

        rationale = (
            f"依据匿名路面统计（时段 {snapshot.period_label}，主路排队 {snapshot.main_queue_len}、"
            f"支路排队 {snapshot.branch_queue_len}、行人 {snapshot.pedestrian_count}、"
            f"占道 {'是' if snapshot.obstruction_detected else '否'}、压线 {snapshot.line_pressing_count}）"
            f"匹配交警离线方案「{chosen.name}」：{chosen.rationale or '按时段与流量特征匹配'}。"
            "仅用于本地模拟信号灯验证，须人工确认，禁止接入真实信号控制系统。"
        )
        reduction = min(
            35.0,
            5.0
            + min(20.0, snapshot.main_queue_len * 1.5)
            + (3.0 if chosen.pedestrian_green_sec >= 20 else 0.0),
        )
        return TimingRecommendation(
            intersection_id=snapshot.intersection_id,
            recommended_plan_id=chosen.plan_id,
            recommended_plan_name=chosen.name,
            rationale=rationale,
            simulation_only=True,
            estimated_queue_reduction_pct=round(reduction, 1),
        )

    @staticmethod
    def _snapshot_valid(
        snapshot: TrafficFlowSnapshot, *, now_ms: int | None = None
    ) -> bool:
        """帧数据与路口归属的基本有效性校验（V03）。

        - timestamp_ms <= 0：无帧 / 陈旧帧 / 源降级（由 get_flow_snapshot 置 0）；
        - intersection_id 空白：路口归属无法确认，拒绝输出正常建议；
        - 负值计数：契约 Field(ge=0) 已挡，这里再兜底防止绕过 pydantic 的调用。
        """
        if now_ms is None:
            now_ms = int(time.time() * 1000)
        age_ms = now_ms - snapshot.timestamp_ms
        if (
            snapshot.timestamp_ms <= 0
            or age_ms < 0
            or age_ms > MAX_FLOW_SNAPSHOT_AGE_MS
        ):
            return False
        if not snapshot.source_site_id or not snapshot.source_site_id.strip():
            return False
        if not snapshot.intersection_id or not snapshot.intersection_id.strip():
            return False
        if min(
            snapshot.main_queue_len,
            snapshot.branch_queue_len,
            snapshot.pedestrian_count,
            snapshot.line_pressing_count,
        ) < 0:
            return False
        return True

    @staticmethod
    def _score(snapshot: TrafficFlowSnapshot, plan: TimingPlanOption) -> float:
        score = 0.0
        if any(
            _period_matches(snapshot.period_label, period)
            for period in plan.applicable_periods
        ):
            score += 4.0

        score += _trigger_score(snapshot, plan.trigger_conditions or {})

        # 物理配时参数：用比值而非连续量硬加分。
        cycle = plan.cycle_sec
        main_share = plan.main_green_sec / cycle
        branch_share = plan.branch_green_sec / cycle
        ped_share = plan.pedestrian_green_sec / cycle
        if snapshot.main_queue_len >= 9 and main_share >= 0.55:
            score += 1.5
        if snapshot.branch_queue_len >= 6 and branch_share >= 0.25:
            score += 1.0
        if (
            snapshot.pedestrian_count >= 8
            or snapshot.obstruction_detected
            or snapshot.line_pressing_count > 0
        ) and ped_share >= 0.2:
            score += 1.5  # 安全疏导方案：过街/清空相位足够长
        return score
